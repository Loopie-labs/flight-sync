"""Streaming FlightAssistant /v1/ API client and dry-run sink."""

from __future__ import annotations

import http.client
import json
import logging
import shutil
import ssl
import time
import urllib.parse
import uuid
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from . import __version__
from .config import DEFAULT_APP_URL, DEFAULT_BASE_URL, PairingConfig, SinkConfig

log = logging.getLogger("fa_sync.client")

_STREAM_CHUNK = 1024 * 1024
_JSONL_MAX_BYTES = 50 * 1024 * 1024


class SinkError(RuntimeError):
    """Error communicating with the upload sink."""

    def __init__(
        self,
        message: str,
        *,
        status_code: int | None = None,
        retryable: bool = True,
        retry_after_sec: float = 0.0,
    ):
        super().__init__(message)
        self.status_code = status_code
        self.retryable = retryable
        self.retry_after_sec = retry_after_sec


@dataclass(frozen=True)
class UploadResult:
    flight_id: str
    status: str
    report_url: str | None


def _open_connection(url: urllib.parse.SplitResult, timeout: float) -> http.client.HTTPConnection:
    host = url.hostname
    if not host:
        raise SinkError(f"Invalid URL (missing hostname): {url.geturl()}", retryable=False)
    if url.scheme == "https":
        port = url.port or 443
        return http.client.HTTPSConnection(
            host, port, timeout=timeout, context=ssl.create_default_context()
        )
    if url.scheme == "http":
        port = url.port or 80
        return http.client.HTTPConnection(host, port, timeout=timeout)
    raise SinkError(f"Unsupported URL scheme: {url.scheme}", retryable=False)


def _target_path(url: urllib.parse.SplitResult) -> str:
    path = url.path or "/"
    if url.query:
        return f"{path}?{url.query}"
    return path


def _safe_filename(name: str) -> str:
    return name.replace('"', "_").replace("\r", "").replace("\n", "")


def _is_retryable_status(status: int) -> bool:
    # 401 and 403 are retried: a wrong API key must not drop the flights logged meanwhile.
    return status in (401, 403, 408, 425, 429) or status >= 500


def _retry_after(resp: http.client.HTTPResponse) -> float:
    """Seconds the server asked us to wait, or 0. The API sends whole seconds, never a date."""
    value = resp.getheader("Retry-After") or ""
    return float(value) if value.isdigit() else 0.0


def _read_json_response(resp: http.client.HTTPResponse) -> tuple[int, Any, str]:
    raw = resp.read()
    text = raw.decode("utf-8", errors="replace")
    parsed: Any = None
    if text:
        try:
            parsed = json.loads(text)
        except json.JSONDecodeError:
            parsed = None
    return resp.status, parsed, text


def _multipart_body_parts(
    fields: list[tuple[str, str]],
    files: list[tuple[str, Path, str]],
    boundary: str,
) -> tuple[int, list[tuple[str, bytes | Path]]]:
    """Build exact Content-Length and streaming segments for multipart/form-data."""
    segments: list[tuple[str, bytes | Path]] = []
    total = 0

    for name, value in fields:
        part = (
            f"--{boundary}\r\n"
            f'Content-Disposition: form-data; name="{name}"\r\n'
            f"Content-Type: application/json; charset=utf-8\r\n\r\n"
            f"{value}\r\n"
        ).encode()
        segments.append(("bytes", part))
        total += len(part)

    for field_name, file_path, content_type in files:
        fname = _safe_filename(file_path.name)
        header = (
            f"--{boundary}\r\n"
            f'Content-Disposition: form-data; name="{field_name}"; filename="{fname}"\r\n'
            f"Content-Type: {content_type}\r\n\r\n"
        ).encode()
        file_size = file_path.stat().st_size
        segments.append(("bytes", header))
        segments.append(("file", file_path))
        segments.append(("bytes", b"\r\n"))
        total += len(header) + file_size + 2

    closing = f"--{boundary}--\r\n".encode()
    segments.append(("bytes", closing))
    total += len(closing)
    return total, segments


class ApiSink:
    """Uploads logs to FlightAssistant /v1/ API (or any compatible custom endpoint)."""

    def __init__(self, sink_cfg: SinkConfig, pairing_cfg: PairingConfig) -> None:
        self._cfg = sink_cfg
        self._pairing_cfg = pairing_cfg
        self._last_retry_after = 0.0

    def _auth_headers(self) -> dict[str, str]:
        headers = {"User-Agent": f"flight-sync/{__version__}"}
        if self._cfg.api_key:
            headers["Authorization"] = f"Bearer {self._cfg.api_key}"
        return headers

    def _resolve_report_url(self, payload: dict[str, Any]) -> str | None:
        """The flight's page on the website, or the API's report link when no website is known."""
        app_url = self._cfg.app_url
        if not app_url and self._cfg.base_url == DEFAULT_BASE_URL:
            app_url = DEFAULT_APP_URL
        if app_url:
            return f"{app_url}/flights/{payload['id']}"
        links = payload.get("links") or {}
        rel = links.get("report") if isinstance(links, dict) else None
        if not rel:
            return None
        return urllib.parse.urljoin(self._cfg.base_url + "/", str(rel).lstrip("/"))

    def _request_json(
        self,
        method: str,
        path: str,
        body_obj: dict[str, Any] | None = None,
        extra_headers: dict[str, str] | None = None,
    ) -> tuple[int, Any, str]:
        url = urllib.parse.urlsplit(f"{self._cfg.base_url}{path}")
        headers = self._auth_headers()
        if extra_headers:
            headers.update(extra_headers)
        body_bytes: bytes | None = None
        if body_obj is not None:
            body_bytes = json.dumps(body_obj).encode("utf-8")
            headers["Content-Type"] = "application/json"
            headers["Content-Length"] = str(len(body_bytes))

        conn: http.client.HTTPConnection | None = None
        try:
            conn = _open_connection(url, self._cfg.timeout_sec)
            conn.request(method, _target_path(url), body=body_bytes, headers=headers)
            resp = conn.getresponse()
            self._last_retry_after = _retry_after(resp)
            return _read_json_response(resp)
        except SinkError:
            raise
        except (OSError, http.client.HTTPException) as exc:
            raise SinkError(f"HTTP error on {method} {path}: {exc}", retryable=True) from exc
        finally:
            if conn is not None:
                conn.close()

    def _request_multipart(
        self,
        path: str,
        fields: list[tuple[str, str]],
        files: list[tuple[str, Path, str]],
        extra_headers: dict[str, str] | None = None,
    ) -> tuple[int, Any, str]:
        url = urllib.parse.urlsplit(f"{self._cfg.base_url}{path}")
        boundary = f"fa-sync-{uuid.uuid4().hex}"
        content_length, segments = _multipart_body_parts(fields, files, boundary)

        headers = self._auth_headers()
        if extra_headers:
            headers.update(extra_headers)
        headers["Content-Type"] = f"multipart/form-data; boundary={boundary}"
        headers["Content-Length"] = str(content_length)

        conn: http.client.HTTPConnection | None = None
        try:
            conn = _open_connection(url, self._cfg.timeout_sec)
            conn.putrequest("POST", _target_path(url))
            for k, v in headers.items():
                conn.putheader(k, v)
            conn.endheaders()

            for kind, payload in segments:
                if kind == "bytes":
                    assert isinstance(payload, bytes)
                    conn.send(payload)
                else:
                    assert isinstance(payload, Path)
                    with payload.open("rb") as fh:
                        while chunk := fh.read(_STREAM_CHUNK):
                            conn.send(chunk)

            resp = conn.getresponse()
            self._last_retry_after = _retry_after(resp)
            return _read_json_response(resp)
        except SinkError:
            raise
        except (OSError, http.client.HTTPException) as exc:
            raise SinkError(
                f"Multipart upload error on POST {path}: {exc}", retryable=True
            ) from exc
        finally:
            if conn is not None:
                conn.close()

    def _presigned_put(self, put_url: str, file_path: Path, headers: dict[str, str]) -> None:
        url = urllib.parse.urlsplit(put_url)
        file_size = file_path.stat().st_size
        req_headers = dict(headers)
        req_headers.setdefault("Content-Type", "application/octet-stream")
        req_headers["Content-Length"] = str(file_size)

        conn: http.client.HTTPConnection | None = None
        try:
            conn = _open_connection(url, self._cfg.timeout_sec)
            conn.putrequest("PUT", _target_path(url))
            for k, v in req_headers.items():
                conn.putheader(k, v)
            conn.endheaders()
            with file_path.open("rb") as fh:
                while chunk := fh.read(_STREAM_CHUNK):
                    conn.send(chunk)
            resp = conn.getresponse()
            status, _parsed, text = _read_json_response(resp)
            if not (200 <= status < 300):
                raise SinkError(
                    f"Presigned PUT failed ({status}): {text[:300]}",
                    status_code=status,
                    retryable=_is_retryable_status(status),
                )
        except SinkError:
            raise
        except (OSError, http.client.HTTPException) as exc:
            raise SinkError(f"Presigned PUT network error: {exc}", retryable=True) from exc
        finally:
            if conn is not None:
                conn.close()

    def upload_ulog(
        self,
        ulog_path: Path,
        *,
        ulog_sha256: str | None = None,
        manifest: dict[str, Any] | None = None,
    ) -> UploadResult:
        from .metadata import sha256_file

        size = ulog_path.stat().st_size
        digest = ulog_sha256 or sha256_file(ulog_path)
        extra_headers = {"X-Content-SHA256": digest}
        threshold = int(self._cfg.presign_threshold_mb * 1024 * 1024)

        if size >= threshold:
            payload: dict[str, Any] = {
                "filename": ulog_path.name,
                "size": size,
                "sha256": digest,
            }
            if manifest is not None:
                payload["manifest"] = manifest
            status, data, text = self._request_json(
                "POST",
                "/v1/flights",
                payload,
                extra_headers=extra_headers,
            )
            if status not in (200, 201, 202) or not isinstance(data, dict):
                raise SinkError(
                    f"Presign init failed ({status}): {text[:300]}",
                    status_code=status,
                    retryable=_is_retryable_status(status),
                    retry_after_sec=self._last_retry_after,
                )
            flight_id = str(data["id"])
            if status != 200:
                upload = data.get("upload") or {}
                put_url = upload.get("url")
                if not put_url:
                    raise SinkError(
                        "Server did not return upload.url for presigned upload", retryable=False
                    )
                self._presigned_put(str(put_url), ulog_path, dict(upload.get("headers") or {}))
                p_status, p_data, p_text = self._request_json(
                    "POST", f"/v1/flights/{flight_id}/process"
                )
                if p_status not in (200, 201, 202) or not isinstance(p_data, dict):
                    raise SinkError(
                        f"Process trigger failed ({p_status}): {p_text[:300]}",
                        status_code=p_status,
                        retryable=_is_retryable_status(p_status),
                        retry_after_sec=self._last_retry_after,
                    )
                data = p_data
            return UploadResult(
                flight_id=flight_id,
                status=str(data.get("status", "processing")),
                report_url=self._resolve_report_url(data),
            )

        fields: list[tuple[str, str]] = [("sha256", digest)]
        if manifest is not None:
            fields.append(("manifest", json.dumps(manifest, separators=(",", ":"))))

        status, data, text = self._request_multipart(
            "/v1/flights",
            fields=fields,
            files=[("file", ulog_path, "application/octet-stream")],
            extra_headers=extra_headers,
        )
        if status not in (200, 201, 202) or not isinstance(data, dict):
            raise SinkError(
                f"ULog upload failed ({status}): {text[:300]}",
                status_code=status,
                retryable=_is_retryable_status(status),
                retry_after_sec=self._last_retry_after,
            )
        return UploadResult(
            flight_id=str(data["id"]),
            status=str(data.get("status", "processing")),
            report_url=self._resolve_report_url(data),
        )

    def poll_ready(self, flight_id: str) -> dict[str, Any]:
        deadline = time.monotonic() + self._cfg.poll_timeout_sec
        while True:
            status, data, text = self._request_json("GET", f"/v1/flights/{flight_id}")
            if status != 200 or not isinstance(data, dict):
                raise SinkError(
                    f"Status poll failed ({status}): {text[:300]}",
                    status_code=status,
                    retryable=_is_retryable_status(status),
                    retry_after_sec=self._last_retry_after,
                )
            flight_status = str(data.get("status", ""))
            if flight_status == "ready":
                return data
            if flight_status == "failed":
                err = data.get("error") or "server processing failed"
                raise SinkError(f"Flight {flight_id} failed processing: {err}", retryable=False)
            if time.monotonic() >= deadline:
                raise SinkError(
                    f"Timed out waiting for flight {flight_id} to become ready "
                    f"(last={flight_status})",
                    retryable=True,
                )
            time.sleep(min(self._cfg.poll_interval_sec, max(0.05, deadline - time.monotonic())))

    def upload_companion(
        self,
        flight_id: str,
        companion_path: Path | None,
        manifest: dict[str, Any],
    ) -> str:
        """Attach companion file + manifest. Returns companion_status."""
        if companion_path is None:
            return "none"

        size = companion_path.stat().st_size
        max_bytes = int(self._pairing_cfg.max_companion_mb * 1024 * 1024)
        ext = companion_path.suffix.lower()
        if ext in (".jsonl", ".ndjson"):
            max_bytes = min(max_bytes, _JSONL_MAX_BYTES)
        if size > max_bytes:
            log.warning(
                "companion_too_large; skipping attachment without blocking ULog",
                extra={
                    "flight_id": flight_id,
                    "file": companion_path.name,
                    "size_bytes": size,
                    "limit_bytes": max_bytes,
                },
            )
            return "skipped_too_large"

        content_type = "application/octet-stream" if ext == ".mcap" else "application/x-ndjson"
        status, _data, text = self._request_multipart(
            f"/v1/flights/{flight_id}/companion",
            fields=[("manifest", json.dumps(manifest, separators=(",", ":")))],
            files=[("files", companion_path, content_type)],
        )
        if status not in (200, 201, 202):
            raise SinkError(
                f"Companion upload failed ({status}): {text[:300]}",
                status_code=status,
                retryable=_is_retryable_status(status),
                retry_after_sec=self._last_retry_after,
            )
        return "attached"

    def upload_program_logs(self, flight_id: str, files: list[Path]) -> str:
        """Attach text logs. A server that refuses or does not know them never fails the flight."""
        error = self._send_logs(flight_id, files)
        refused = files if error else []
        if error and len(files) > 1:
            # One file nobody can read must not cost the others.
            refused = []
            for path in files:
                if reason := self._send_logs(flight_id, [path]):
                    refused.append(path)
                    error = reason
        if refused:
            log.warning(
                "the server did not take these program logs",
                extra={
                    "flight_id": flight_id,
                    "files": [path.name for path in refused],
                    "error": error,
                },
            )
        return "attached" if len(refused) < len(files) else "refused"

    def _send_logs(self, flight_id: str, files: list[Path]) -> str | None:
        """Send them in one request. Returns why the server refused them, or None."""
        status, _data, text = self._request_multipart(
            f"/v1/flights/{flight_id}/companion",
            fields=[],
            files=[("logs", path, "text/plain; charset=utf-8") for path in files],
        )
        if status in (200, 201, 202):
            return None
        if status == 409 or _is_retryable_status(status):  # 409: its data is being loaded
            raise SinkError(
                f"Program log upload failed ({status}): {text[:300]}",
                status_code=status,
                retryable=True,
                retry_after_sec=self._last_retry_after,
            )
        return f"{status}: {text[:300]}"


class DryRunSink:
    """Writes artifacts and manifest to a local directory without network calls."""

    def __init__(self, sink_cfg: SinkConfig, pairing_cfg: PairingConfig) -> None:
        self._root = sink_cfg.dry_run_dir
        self._pairing_cfg = pairing_cfg
        self._root.mkdir(parents=True, exist_ok=True)
        self._flight_dirs: dict[str, Path] = {}

    def _dir_for(self, key: str) -> Path:
        out = self._root / key
        out.mkdir(parents=True, exist_ok=True)
        return out

    def upload_ulog(
        self,
        ulog_path: Path,
        *,
        ulog_sha256: str | None = None,
        manifest: dict[str, Any] | None = None,
    ) -> UploadResult:
        from .metadata import sha256_file

        digest = (ulog_sha256 or sha256_file(ulog_path))[:12]
        flight_id = f"dryrun-{digest}"
        out_dir = self._dir_for(digest)
        shutil.copy2(ulog_path, out_dir / ulog_path.name)
        self._flight_dirs[flight_id] = out_dir
        report_path = (out_dir / "payload_summary.json").resolve()
        return UploadResult(flight_id=flight_id, status="ready", report_url=report_path.as_uri())

    def upload_program_logs(self, flight_id: str, files: list[Path]) -> str:
        out_dir = self._flight_dirs.get(flight_id) or self._dir_for(
            flight_id.removeprefix("dryrun-")
        )
        (out_dir / "program_logs").mkdir(exist_ok=True)
        for path in files:
            shutil.copy2(path, out_dir / "program_logs" / path.name)
        return "attached"

    def poll_ready(self, flight_id: str) -> dict[str, Any]:
        return {"id": flight_id, "status": "ready"}

    def upload_companion(
        self,
        flight_id: str,
        companion_path: Path | None,
        manifest: dict[str, Any],
    ) -> str:
        digest = flight_id.removeprefix("dryrun-")
        out_dir = self._flight_dirs.get(flight_id) or self._dir_for(digest)
        companion_status = "none"
        if companion_path is not None:
            size = companion_path.stat().st_size
            max_bytes = int(self._pairing_cfg.max_companion_mb * 1024 * 1024)
            if companion_path.suffix.lower() in (".jsonl", ".ndjson"):
                max_bytes = min(max_bytes, _JSONL_MAX_BYTES)
            if size > max_bytes:
                companion_status = "skipped_too_large"
            else:
                shutil.copy2(companion_path, out_dir / companion_path.name)
                companion_status = "attached"

        (out_dir / "manifest.json").write_text(
            json.dumps(manifest, indent=2) + "\n", encoding="utf-8"
        )
        summary = {
            "flight_id": flight_id,
            "mode": "dry_run",
            "companion_status": companion_status,
            "pairing_status": (manifest.get("pairing") or {}).get("status"),
            "ulog": ((manifest.get("artifacts") or {}).get("ulog") or {}).get("filename"),
            "companion": ((manifest.get("artifacts") or {}).get("companion") or {}).get("filename"),
        }
        (out_dir / "payload_summary.json").write_text(
            json.dumps(summary, indent=2) + "\n", encoding="utf-8"
        )
        return companion_status
