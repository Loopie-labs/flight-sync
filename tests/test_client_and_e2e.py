from __future__ import annotations

import email.parser
import hashlib
import json
import struct
import threading
import uuid
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Any

from fa_sync.config import (
    AgentConfig,
    Config,
    NotifyConfig,
    PairingConfig,
    RetryConfig,
    SinkConfig,
    WatchConfig,
)
from fa_sync.daemon import SyncEngine
from fa_sync.metadata import ULOG_MAGIC
from fa_sync.watcher import MCAP_MAGIC


def _write_ulog(path: Path, size: int = 8192, seed: bytes = b"A") -> Path:
    hdr = ULOG_MAGIC + b"\x01" + struct.pack("<Q", 1_000_000)
    body = hdr + (seed * size)
    path.write_bytes(body[:size])
    return path


def _write_mcap(path: Path, payload: bytes = b"mcap-content") -> Path:
    path.write_bytes(MCAP_MAGIC + payload + MCAP_MAGIC)
    return path


def _parse_multipart(content_type: str, body: bytes) -> tuple[dict[str, str], dict[str, bytes]]:
    raw = f"Content-Type: {content_type}\r\nMIME-Version: 1.0\r\n\r\n".encode() + body
    msg = email.parser.BytesParser().parsebytes(raw)
    fields: dict[str, str] = {}
    files: dict[str, bytes] = {}
    for part in msg.walk():
        if part.is_multipart():
            continue
        name = part.get_param("name", header="content-disposition")
        filename = part.get_filename()
        payload = part.get_payload(decode=True) or b""
        if filename:
            files[filename] = payload
        elif name:
            fields[str(name)] = payload.decode("utf-8")
    return fields, files


class MockState:
    def __init__(self) -> None:
        self.lock = threading.Lock()
        self.outage = False
        self.flights: dict[str, dict[str, Any]] = {}
        self.webhooks: list[dict[str, Any]] = []
        self.presigned_blobs: dict[str, bytes] = {}
        self.auth_headers: list[str] = []
        self.sha_headers: list[str] = []
        self.initial_manifests: list[dict[str, Any] | None] = []


def _start_mock_server() -> tuple[ThreadingHTTPServer, MockState, str]:
    state = MockState()

    class Handler(BaseHTTPRequestHandler):
        def log_message(self, _fmt: str, *_args: object) -> None:
            return

        def _send_json(self, code: int, obj: dict[str, Any]) -> None:
            body = json.dumps(obj).encode("utf-8")
            self.send_response(code)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def _read_body(self) -> bytes:
            length = int(self.headers.get("Content-Length", "0"))
            return self.rfile.read(length) if length else b""

        def do_POST(self) -> None:
            body = self._read_body()
            if self.path == "/webhook":
                with state.lock:
                    state.webhooks.append(json.loads(body.decode("utf-8")))
                self._send_json(200, {"ok": True})
                return

            with state.lock:
                state.auth_headers.append(self.headers.get("Authorization", ""))
                if state.outage:
                    self._send_json(503, {"error": "simulated_outage"})
                    return

            if self.path == "/v1/flights":
                ctype = self.headers.get("Content-Type", "")
                sha_hdr = self.headers.get("X-Content-SHA256", "")
                if ctype.startswith("multipart/form-data"):
                    fields, files = _parse_multipart(ctype, body)
                    fname, content = next(iter(files.items()))
                    fid = f"flt-{uuid.uuid4().hex[:8]}"
                    init_man = json.loads(fields["manifest"]) if "manifest" in fields else None
                    with state.lock:
                        state.sha_headers.append(sha_hdr)
                        state.initial_manifests.append(init_man)
                        state.flights[fid] = {
                            "id": fid,
                            "filename": fname,
                            "ulog_sha256": hashlib.sha256(content).hexdigest(),
                            "ulog_size": len(content),
                            "status": "processing",
                            "polls": 0,
                            "companion": None,
                            "manifest": None,
                        }
                    self._send_json(
                        202,
                        {
                            "id": fid,
                            "status": "processing",
                            "links": {"report": f"/v1/flights/{fid}/report"},
                        },
                    )
                    return

                data = json.loads(body.decode("utf-8"))
                fid = f"flt-{uuid.uuid4().hex[:8]}"
                with state.lock:
                    state.sha_headers.append(sha_hdr)
                    state.initial_manifests.append(data.get("manifest"))
                    state.flights[fid] = {
                        "id": fid,
                        "filename": data["filename"],
                        "ulog_sha256": None,
                        "ulog_size": data["size"],
                        "status": "awaiting_upload",
                        "polls": 0,
                        "companion": None,
                        "manifest": None,
                    }
                port = self.server.server_port
                self._send_json(
                    201,
                    {
                        "id": fid,
                        "status": "awaiting_upload",
                        "upload": {"url": f"http://127.0.0.1:{port}/presigned/{fid}"},
                        "links": {
                            "report": f"/v1/flights/{fid}/report",
                            "process": f"/v1/flights/{fid}/process",
                        },
                    },
                )
                return

            if self.path.startswith("/v1/flights/") and self.path.endswith("/process"):
                fid = self.path.split("/")[3]
                with state.lock:
                    blob = state.presigned_blobs[fid]
                    state.flights[fid]["ulog_sha256"] = hashlib.sha256(blob).hexdigest()
                    state.flights[fid]["status"] = "processing"
                self._send_json(
                    202,
                    {
                        "id": fid,
                        "status": "processing",
                        "links": {"report": f"/v1/flights/{fid}/report"},
                    },
                )
                return

            if self.path.startswith("/v1/flights/") and self.path.endswith("/companion"):
                fid = self.path.split("/")[3]
                ctype = self.headers.get("Content-Type", "")
                fields, files = _parse_multipart(ctype, body)
                manifest = json.loads(fields["manifest"]) if "manifest" in fields else None
                fname, content = next(iter(files.items()))
                with state.lock:
                    state.flights[fid]["companion"] = {
                        "filename": fname,
                        "sha256": hashlib.sha256(content).hexdigest(),
                        "size": len(content),
                    }
                    state.flights[fid]["manifest"] = manifest
                self._send_json(200, {"attached": True})
                return

            self._send_json(404, {"error": "not_found"})

        def do_PUT(self) -> None:
            body = self._read_body()
            if self.path.startswith("/presigned/"):
                fid = self.path.split("/")[2]
                with state.lock:
                    state.presigned_blobs[fid] = body
                self.send_response(200)
                self.send_header("Content-Length", "0")
                self.end_headers()
                return
            self._send_json(404, {"error": "not_found"})

        def do_GET(self) -> None:
            with state.lock:
                if state.outage:
                    self._send_json(503, {"error": "simulated_outage"})
                    return
                if self.path.startswith("/v1/flights/"):
                    fid = self.path.split("/")[3]
                    rec = state.flights.get(fid)
                    if not rec:
                        self._send_json(404, {"error": "not_found"})
                        return
                    rec["polls"] += 1
                    rec["status"] = "ready"
                    self._send_json(
                        200,
                        {
                            "id": fid,
                            "status": "ready",
                            "links": {"report": f"/v1/flights/{fid}/report"},
                        },
                    )
                    return
            self._send_json(404, {"error": "not_found"})

    server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    return server, state, f"http://127.0.0.1:{server.server_port}"


def test_paired_upload_outage_recovery_and_dedup(tmp_path: Path) -> None:
    server, state, base_url = _start_mock_server()
    try:
        px4_dir = tmp_path / "px4"
        comp_dir = tmp_path / "comp"
        px4_dir.mkdir()
        comp_dir.mkdir()
        ulg = _write_ulog(px4_dir / "flight1.ulg", size=8192, seed=b"X")
        mcap = _write_mcap(comp_dir / "bag1.mcap", payload=b"real-bag-bytes")

        cfg = Config(
            agent=AgentConfig(vehicle_id="test-quad", state_db=tmp_path / "q.db"),
            sink=SinkConfig(
                mode="api",
                base_url=base_url,
                api_key="fi_test_key",
                poll_interval_sec=0.05,
                poll_timeout_sec=5.0,
            ),
            watch=WatchConfig(px4_dirs=(px4_dir,), companion_dirs=(comp_dir,), settle_sec=0.0),
            pairing=PairingConfig(enabled=True, grace_wait_sec=0.0),
            retry=RetryConfig(initial_backoff_sec=0.1, max_backoff_sec=0.2, jitter_ratio=0.0),
            notify=NotifyConfig(print_report_url=False, webhook_url=f"{base_url}/webhook"),
        )
        engine = SyncEngine(cfg)
        try:
            # Simulate outage
            state.outage = True
            res = engine.run_once(now_mono=10.0)
            assert res["enqueued"] == 1
            assert res["completed"] == 0
            assert engine.queue.stats()["uploading_ulog"] == 1

            # Restore connectivity and flush
            state.outage = False
            # Backdate next_attempt_at via requeue simulation
            engine.queue._conn.execute("UPDATE uploads SET next_attempt_at = 0")
            engine.queue._conn.commit()
            res = engine.run_once(now_mono=11.0)
            assert res["completed"] == 1
            assert engine.queue.stats()["done"] == 1

            # Re-run with a copied file of identical content -> zero duplicates
            _write_ulog(px4_dir / "flight1_dup.ulg", size=8192, seed=b"X")
            res2 = engine.run_once(now_mono=12.0)
            assert res2["enqueued"] == 0
            assert len(state.flights) == 1

            rec = next(iter(state.flights.values()))
            assert rec["ulog_sha256"] == hashlib.sha256(ulg.read_bytes()).hexdigest()
            assert rec["companion"]["sha256"] == hashlib.sha256(mcap.read_bytes()).hexdigest()
            assert rec["manifest"]["vehicle_id"] == "test-quad"
            assert rec["manifest"]["pairing"]["status"] == "paired"
            assert state.auth_headers[0] == "Bearer fi_test_key"
            assert state.sha_headers[-1] == hashlib.sha256(ulg.read_bytes()).hexdigest()
            assert state.initial_manifests[-1] is not None
            assert state.initial_manifests[-1]["vehicle_id"] == "test-quad"
            assert len(state.webhooks) == 1
            assert state.webhooks[0]["flight_id"] == rec["id"]
        finally:
            engine.close()
    finally:
        server.shutdown()


def test_presigned_upload_and_oversized_companion_skip(tmp_path: Path) -> None:
    server, state, base_url = _start_mock_server()
    try:
        px4_dir = tmp_path / "px4"
        comp_dir = tmp_path / "comp"
        px4_dir.mkdir()
        comp_dir.mkdir()
        ulg = _write_ulog(px4_dir / "big.ulg", size=12000, seed=b"B")
        _write_mcap(comp_dir / "huge.mcap", payload=b"z" * 2048)

        cfg = Config(
            agent=AgentConfig(state_db=tmp_path / "q.db"),
            sink=SinkConfig(
                mode="api",
                base_url=base_url,
                presign_threshold_mb=0.005,  # force presigned path (~5 KB)
                poll_interval_sec=0.05,
            ),
            watch=WatchConfig(px4_dirs=(px4_dir,), companion_dirs=(comp_dir,), settle_sec=0.0),
            pairing=PairingConfig(enabled=True, grace_wait_sec=0.0, max_companion_mb=0.001),
            notify=NotifyConfig(print_report_url=False),
        )
        engine = SyncEngine(cfg)
        try:
            res = engine.run_once(now_mono=10.0)
            assert res["completed"] == 1
            rec = next(iter(state.flights.values()))
            assert rec["ulog_sha256"] == hashlib.sha256(ulg.read_bytes()).hexdigest()
            assert state.sha_headers[-1] == hashlib.sha256(ulg.read_bytes()).hexdigest()
            assert state.initial_manifests[-1] is not None
            assert rec["companion"] is None
            assert engine.queue.list_recent(1)[0].companion_status == "skipped_too_large"
        finally:
            engine.close()
    finally:
        server.shutdown()


def test_dry_run_sink(tmp_path: Path) -> None:
    px4_dir = tmp_path / "px4"
    comp_dir = tmp_path / "comp"
    dry_dir = tmp_path / "dry"
    px4_dir.mkdir()
    comp_dir.mkdir()
    _write_ulog(px4_dir / "flight.ulg", size=4096, seed=b"D")
    _write_mcap(comp_dir / "bag.mcap", payload=b"dry-bag")

    cfg = Config(
        agent=AgentConfig(vehicle_id="dry-quad", state_db=tmp_path / "q.db"),
        sink=SinkConfig(mode="dry_run", dry_run_dir=dry_dir),
        watch=WatchConfig(px4_dirs=(px4_dir,), companion_dirs=(comp_dir,), settle_sec=0.0),
        pairing=PairingConfig(enabled=True, grace_wait_sec=0.0),
        notify=NotifyConfig(print_report_url=False),
    )
    engine = SyncEngine(cfg)
    try:
        res = engine.run_once(now_mono=1.0)
        assert res["completed"] == 1
        bundles = list(dry_dir.iterdir())
        assert len(bundles) == 1
        manifest = json.loads((bundles[0] / "manifest.json").read_text(encoding="utf-8"))
        summary = json.loads((bundles[0] / "payload_summary.json").read_text(encoding="utf-8"))
        assert manifest["vehicle_id"] == "dry-quad"
        assert summary["companion_status"] == "attached"
        assert (bundles[0] / "flight.ulg").is_file()
        assert (bundles[0] / "bag.mcap").is_file()
    finally:
        engine.close()
