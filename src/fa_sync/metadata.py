"""Best-effort artifact metadata and time-window extraction."""

from __future__ import annotations

import hashlib
import json
import os
import re
import socket
import struct
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

ULOG_MAGIC = b"ULog\x01\x12\x35"
_HASH_CHUNK = 1024 * 1024
_ULOG_HEADER_SCAN_BYTES = 64 * 1024
_INFO_KEYS = frozenset({"ver_sw", "ver_sw_release", "sys_name", "ver_hw", "ver_sw_branch"})
_START_NS_RE = re.compile(r"nanoseconds_since_epoch:\s*(\d+)")
_DURATION_NS_RE = re.compile(r"duration:\s*(?:\n\s*)?nanoseconds:\s*(\d+)", re.MULTILINE)


def sha256_file(path: Path) -> str:
    """Compute SHA-256 hex digest streaming in 1 MB chunks."""
    digest = hashlib.sha256()
    with path.open("rb") as fh:
        while chunk := fh.read(_HASH_CHUNK):
            digest.update(chunk)
    return digest.hexdigest()


def _file_time_bounds(path: Path) -> tuple[float, float]:
    st = path.stat()
    end_ts = float(st.st_mtime)
    birth = getattr(st, "st_birthtime", None)
    start_ts = float(birth) if birth is not None else float(st.st_ctime)
    if start_ts > end_ts:
        start_ts = end_ts
    return start_ts, end_ts


def _parse_ulog_info_messages(path: Path) -> tuple[dict[str, str], int | None]:
    """Scan initial ULog header + INFO messages without external dependencies.

    Returns (info_map, header_timestamp_us).
    """
    info: dict[str, str] = {}
    header_ts_us: int | None = None
    try:
        with path.open("rb") as fh:
            data = fh.read(_ULOG_HEADER_SCAN_BYTES)
    except OSError:
        return info, header_ts_us

    if len(data) < 16 or not data.startswith(ULOG_MAGIC):
        return info, header_ts_us

    header_ts_us = struct.unpack_from("<Q", data, 8)[0]
    pos = 16
    # Skip optional flag bits message ('B') and scan header section until data section ('D'/'L'/'C')
    while pos + 3 <= len(data):
        msg_size, msg_type = struct.unpack_from("<HB", data, pos)
        pos += 3
        if pos + msg_size > len(data):
            break
        payload = data[pos : pos + msg_size]
        pos += msg_size

        if msg_type == ord("I") and len(payload) >= 2:
            key_len = payload[0]
            if 1 + key_len <= len(payload):
                raw_key = payload[1 : 1 + key_len].decode("utf-8", errors="ignore")
                raw_val = payload[1 + key_len :]
                parts = raw_key.split(" ", 1)
                if len(parts) == 2:
                    type_name, name = parts
                    if name in _INFO_KEYS:
                        if type_name.startswith("char["):
                            info[name] = raw_val.decode("utf-8", errors="ignore").rstrip("\x00")
                        elif type_name == "uint32_t" and len(raw_val) == 4:
                            info[name] = str(struct.unpack("<I", raw_val)[0])
        elif msg_type in (ord("D"), ord("L"), ord("A"), ord("O")):
            break

    return info, header_ts_us


def discover_metadata(vehicle_id_override: str, ulog_path: Path | None) -> dict[str, Any]:
    """Collect best-effort vehicle/firmware metadata without failing on missing fields."""
    hostname = socket.gethostname()
    vehicle_id = (
        vehicle_id_override.strip() or os.environ.get("FA_VEHICLE_ID", "").strip() or hostname
    )

    firmware: str | None = None
    git_commit: str | None = None
    airframe: str | None = None
    hardware: str | None = None

    if ulog_path is not None and ulog_path.is_file():
        info, _ = _parse_ulog_info_messages(ulog_path)
        ver_sw = info.get("ver_sw")
        ver_rel = info.get("ver_sw_release")
        branch = info.get("ver_sw_branch")
        if ver_sw:
            git_commit = ver_sw[:12]
        if ver_rel or branch:
            firmware = f"{ver_rel or ''} {branch or ''}".strip() or None
        elif ver_sw:
            firmware = ver_sw[:12]
        airframe = info.get("sys_name") or None
        hardware = info.get("ver_hw") or None

    return {
        "vehicle_id": vehicle_id,
        "hostname": hostname,
        "firmware": firmware,
        "git_commit": git_commit,
        "airframe": airframe,
        "hardware": hardware,
    }


def extract_ulog_window(path: Path) -> tuple[float, float]:
    """Return estimated [start_utc_s, end_utc_s] for a PX4 ULog file."""
    return _file_time_bounds(path)


def _parse_iso_or_epoch(value: Any) -> float | None:
    if isinstance(value, (int, float)) and not isinstance(value, bool):
        v = float(value)
        if v > 1e17:  # nanoseconds
            return v / 1e9
        if v > 1e14:  # microseconds
            return v / 1e6
        if v > 1e11:  # milliseconds
            return v / 1e3
        if v > 1e8:  # seconds since epoch
            return v
        return None
    if isinstance(value, str):
        text = value.strip()
        if not text:
            return None
        try:
            dt = datetime.fromisoformat(text.replace("Z", "+00:00"))
            if dt.tzinfo is None:
                dt = dt.replace(tzinfo=timezone.utc)
            return dt.timestamp()
        except ValueError:
            return None
    return None


def _parse_ros2_metadata_yaml(metadata_path: Path) -> tuple[float, float] | None:
    """Parse start time and duration from a ROS 2 bag metadata.yaml without PyYAML."""
    try:
        content = metadata_path.read_text(encoding="utf-8", errors="ignore")
    except OSError:
        return None

    start_match = _START_NS_RE.search(content)
    if not start_match:
        return None
    start_s = int(start_match.group(1)) / 1e9
    dur_match = _DURATION_NS_RE.search(content)
    duration_s = (int(dur_match.group(1)) / 1e9) if dur_match else 0.0
    if start_s <= 1e8:
        return None
    return start_s, max(start_s, start_s + duration_s)


def _parse_jsonl_window(path: Path) -> tuple[float, float] | None:
    """Inspect first and last non-empty JSONL lines for timestamp fields."""
    try:
        size = path.stat().st_size
        if size == 0:
            return None
        with path.open("rb") as fh:
            first_raw = fh.readline(65536).decode("utf-8", errors="ignore").strip()
            tail_offset = max(0, size - 65536)
            fh.seek(tail_offset)
            tail_lines = [
                ln.strip()
                for ln in fh.read().decode("utf-8", errors="ignore").splitlines()
                if ln.strip()
            ]
    except OSError:
        return None

    if not first_raw or not tail_lines:
        return None
    try:
        first_obj = json.loads(first_raw)
        last_obj = json.loads(tail_lines[-1])
    except json.JSONDecodeError:
        return None
    if not isinstance(first_obj, dict) or not isinstance(last_obj, dict):
        return None

    for key in ("timestamp", "ts", "time_utc", "t_utc", "time"):
        t0 = _parse_iso_or_epoch(first_obj.get(key))
        t1 = _parse_iso_or_epoch(last_obj.get(key))
        if t0 is not None and t1 is not None and t1 >= t0:
            return t0, t1
    return None


def extract_companion_window(path: Path) -> tuple[float, float]:
    """Return estimated [start_utc_s, end_utc_s] for a companion .mcap or .jsonl log."""
    if path.suffix.lower() == ".mcap":
        meta_yaml = path.parent / "metadata.yaml"
        if meta_yaml.is_file():
            parsed = _parse_ros2_metadata_yaml(meta_yaml)
            if parsed is not None:
                return parsed
    elif path.suffix.lower() in (".jsonl", ".ndjson"):
        parsed = _parse_jsonl_window(path)
        if parsed is not None:
            return parsed

    return _file_time_bounds(path)
