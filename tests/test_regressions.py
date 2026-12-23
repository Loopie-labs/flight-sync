"""Problems that a default install ran into with v0.1.0."""

from __future__ import annotations

import json
import os
import re
import struct
import time
from pathlib import Path

import pytest

import fa_sync.metadata as metadata
import fa_sync.watcher as watcher_module
from fa_sync.cli import main
from fa_sync.client import ApiSink, SinkError
from fa_sync.config import Config, PairingConfig, SinkConfig, WatchConfig, load_config
from fa_sync.daemon import SyncEngine
from fa_sync.metadata import (
    MCAP_FOOTER,
    ULOG_MAGIC,
    discover_metadata,
    extract_companion_window,
    extract_ulog_window,
)
from fa_sync.queue import UploadQueue
from fa_sync.watcher import MCAP_MAGIC, DirectoryWatcher

ROOT = Path(__file__).resolve().parents[1]


def ulog_with_data(path: Path, seconds: int, *, cut: int = 0) -> Path:
    start = 5_000_000
    out = ULOG_MAGIC + b"\x01" + struct.pack("<Q", start)
    for i in range(seconds * 100 + 1):
        payload = struct.pack("<HQ", 3, start + i * 10_000) + b"D\x00\x05" * 10
        out += struct.pack("<HB", len(payload), ord("D")) + payload
    path.write_bytes(out[: len(out) - cut])
    return path


def mcap_with_statistics(path: Path, start_ns: int, end_ns: int) -> Path:
    stats = struct.pack("<QHIIIIQQ", 10, 1, 1, 0, 0, 1, start_ns, end_ns) + struct.pack("<I", 0)
    body = MCAP_MAGIC + b"\x01" + struct.pack("<Q", 4) + b"data"
    summary_at = len(body)
    body += b"\x0b" + struct.pack("<Q", len(stats)) + stats
    body += MCAP_FOOTER.pack(0x02, 20, summary_at, 0, 0)
    path.write_bytes(body + MCAP_MAGIC)
    return path


def test_default_server_is_the_api_host(tmp_path: Path) -> None:
    # https://flightassistant.app is the website: it answers 404 on /v1/flights.
    assert SinkConfig().base_url == "https://api.flightassistant.app"
    assert load_config(ROOT / "config/config.example.toml").sink.base_url == SinkConfig().base_url


@pytest.mark.parametrize("cut", [0, 17])
def test_ulog_window_uses_the_length_of_the_log(tmp_path: Path, cut: int) -> None:
    log = ulog_with_data(tmp_path / "f.ulg", 60, cut=cut)
    os.utime(log, (1_700_000_060, 1_700_000_060))
    start, end = extract_ulog_window(log)
    assert end == 1_700_000_060
    assert end - start == pytest.approx(60, abs=0.05)


def test_mcap_window_comes_from_the_file_before_metadata_yaml(tmp_path: Path) -> None:
    second = 1_000_000_000
    split = mcap_with_statistics(
        tmp_path / "bag_1.mcap", 1_700_000_100 * second, 1_700_000_160 * second
    )
    (tmp_path / "metadata.yaml").write_text(
        "duration:\n  nanoseconds: 900000000000\n"
        "starting_time:\n  nanoseconds_since_epoch: 1700000000000000000\n"
    )
    assert extract_companion_window(split) == (1_700_000_100.0, 1_700_000_160.0)
    # Simulation time is not a wall clock.
    simulated = mcap_with_statistics(tmp_path / "bag_2.mcap", 5 * second, 65 * second)
    assert extract_companion_window(simulated)[0] == 1_700_000_000.0


def test_vehicle_id_is_never_the_hostname(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv("FA_VEHICLE_ID", raising=False)
    found = discover_metadata("", None)
    assert found["vehicle_id"] is None
    assert found["hostname"]


def test_once_and_inspect_wait_for_files_to_settle(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    logs = tmp_path / "logs"
    logs.mkdir()
    ulog_with_data(logs / "f.ulg", 3)
    cfg = tmp_path / "c.toml"
    cfg.write_text(
        f'[agent]\nstate_db = "{tmp_path}/q.db"\n'
        f'[sink]\nmode = "dry_run"\ndry_run_dir = "{tmp_path}/out"\n'
        f'[watch]\npx4_dirs = ["{logs}"]\nsettle_sec = 0.3\n'
        "[notify]\nprint_report_url = false\n"
    )
    assert main(["inspect", "--config", str(cfg)]) == 0
    assert len(json.loads(capsys.readouterr().out)["pairs"]) == 1
    assert main(["once", "--config", str(cfg)]) == 0
    assert json.loads(capsys.readouterr().out)["completed"] == 1


def test_settled_files_are_read_once(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    ulog_with_data(tmp_path / "f.ulg", 3)
    reads: list[Path] = []
    real = metadata.extract_ulog_window
    monkeypatch.setattr(
        watcher_module, "extract_ulog_window", lambda path: reads.append(path) or real(path)
    )
    watcher = DirectoryWatcher(WatchConfig(px4_dirs=(tmp_path,), settle_sec=0.0))
    for now in (1.0, 2.0, 3.0):
        assert len(watcher.scan(now_mono=now)[0]) == 1
    assert len(reads) == 1


class RefusingSink:
    def __init__(self, error: SinkError) -> None:
        self.error = error

    def upload_ulog(self, *_args: object, **_kwargs: object) -> None:
        raise self.error


def test_wait_the_server_asks_for_is_kept(tmp_path: Path) -> None:
    logs = tmp_path / "logs"
    logs.mkdir()
    ulog_with_data(logs / "f.ulg", 3)
    error = SinkError("monthly limit", status_code=429, retry_after_sec=86_400.0)
    with UploadQueue(tmp_path / "q.db") as queue:
        cfg = Config(watch=WatchConfig(px4_dirs=(logs,), settle_sec=0.0))
        SyncEngine(cfg, queue=queue, sink=RefusingSink(error)).run_once()
        job = queue.list_recent()[0]
    assert job.status != "failed"
    assert job.next_attempt_at - time.time() > 86_000


def test_service_can_write_its_queue() -> None:
    service = (ROOT / "config/fa-sync.service.template").read_text()
    readme = (ROOT / "README.md").read_text()
    assert "StateDirectory=flight-sync" in service
    assert re.search(r'state_db = "/var/lib/flight-sync/queue\.db"', readme)


@pytest.mark.parametrize(
    ("sink", "expected"),
    [
        (SinkConfig(), "https://flightassistant.app/flights/f1"),
        (SinkConfig(base_url="http://lab:8080"), "http://lab:8080/v1/flights/f1/report"),
        (SinkConfig(base_url="http://lab:8080", app_url="http://lab"), "http://lab/flights/f1"),
    ],
)
def test_report_link_opens_in_a_browser(sink: SinkConfig, expected: str) -> None:
    flight = {"id": "f1", "links": {"report": "/v1/flights/f1/report"}}
    assert ApiSink(sink, PairingConfig())._resolve_report_url(flight) == expected


@pytest.mark.parametrize(("folder_gone", "status"), [(False, "failed"), (True, "uploading_ulog")])
def test_deleted_log_is_not_retried_forever(
    tmp_path: Path, folder_gone: bool, status: str
) -> None:
    logs = tmp_path / "logs"
    logs.mkdir()
    log = ulog_with_data(logs / "f.ulg", 3)

    class ReadingSink:
        def upload_ulog(self, path: Path, **_kwargs: object) -> None:
            log.unlink()
            if folder_gone:
                logs.rmdir()
            path.stat()

    with UploadQueue(tmp_path / "q.db") as queue:
        cfg = Config(watch=WatchConfig(px4_dirs=(logs,), settle_sec=0.0))
        SyncEngine(cfg, queue=queue, sink=ReadingSink()).run_once()
        assert queue.list_recent()[0].status == status
