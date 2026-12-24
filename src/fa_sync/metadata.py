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
_ULOG_TAIL_BYTES = 64 * 1024
_ULOG_MAX_MESSAGE = 8 * 1024
_ULOG_MIN_CHAIN = 8
_ULOG_TYPES = frozenset(b"ABCDFILMOPQRS")
_ULOG_GPS_SCAN_BYTES = 8 * 1024 * 1024
_ULOG_GPS_TOPICS = ("vehicle_gps_position", "sensor_gps")
_ULOG_SIZES = {
    **dict.fromkeys(("uint64_t", "int64_t", "double"), 8),
    **dict.fromkeys(("uint32_t", "int32_t", "float"), 4),
    **dict.fromkeys(("uint16_t", "int16_t"), 2),
    **dict.fromkeys(("uint8_t", "int8_t", "bool", "char"), 1),
}
_COPIED_AFTER_SEC = 60.0
_MAX_FLIGHT_US = 7 * 24 * 3600 * 1_000_000
MCAP_FOOTER = struct.Struct("<BQQQI")  # opcode, length, summary start, summary offsets, CRC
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
    # Never the hostname: many companions are called "ubuntu", and the server groups flights by this
    # id when the log has none. The manifest carries the hostname in a field of its own.
    vehicle_id = vehicle_id_override.strip() or os.environ.get("FA_VEHICLE_ID", "").strip() or None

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
    start, end, _known = ulog_window(path)
    return start, end


def ulog_window(path: Path) -> tuple[float, float, bool]:
    """Start and end of a PX4 ULog file, and whether they are more than a guess.

    The end is the file's last write, on the clock the companion's programs use too. A log copied
    here later was written long after the flight. The GPS time in it shows that, and then counts.
    Linux keeps no usable creation time, so the start comes from the length of the log itself.
    """
    start, end = _file_time_bounds(path)
    times = _ulog_times(path)
    if times is None:
        return start, end, False
    start_us, last_us = times
    gps = _ulog_gps_offset(path)
    if gps is not None and end - (gps + last_us / 1e6) > _COPIED_AFTER_SEC:
        end = gps + last_us / 1e6
    return end - (last_us - start_us) / 1e6, end, True


def _ulog_gps_offset(path: Path) -> float | None:
    """UTC minus the log's own time, from the first GPS message that has UTC."""
    try:
        with path.open("rb") as fh:
            data = fh.read(_ULOG_GPS_SCAN_BYTES)
    except OSError:
        return None
    utc_at: dict[str, int] = {}
    topics: dict[int, int] = {}
    pos = 16
    while pos + 3 <= len(data):
        size, kind = struct.unpack_from("<HB", data, pos)
        body, pos = pos + 3, pos + 3 + size
        if pos > len(data) or kind not in _ULOG_TYPES:
            break
        if kind == ord("F"):
            name, _, fields = data[body:pos].decode("ascii", "ignore").partition(":")
            if name in _ULOG_GPS_TOPICS:
                offset = 0
                for item in fields.split(";"):
                    type_name, _, field_name = item.partition(" ")
                    if field_name == "time_utc_usec":
                        utc_at[name] = offset
                        break
                    if type_name not in _ULOG_SIZES:
                        break
                    offset += _ULOG_SIZES[type_name]
        elif kind == ord("A") and size > 3:
            name = data[body + 3 : pos].decode("ascii", "ignore")
            if name in utc_at:
                topics[struct.unpack_from("<H", data, body + 1)[0]] = utc_at[name]
        elif kind == ord("D") and size >= 10 and topics:
            offset = topics.get(struct.unpack_from("<H", data, body)[0], -1)
            if 0 <= offset <= size - 10:
                at_us = struct.unpack_from("<Q", data, body + 2)[0]
                utc_us = struct.unpack_from("<Q", data, body + 2 + offset)[0]
                if 1.5e15 < utc_us < 4e15:  # 0 or a date long ago without a fix
                    return (utc_us - at_us) / 1e6
    return None


def _ulog_times(path: Path) -> tuple[int, int] | None:
    """The header's timestamp and that of the last data message, read from the file's tail."""
    try:
        with path.open("rb") as fh:
            header = fh.read(16)
            size = fh.seek(0, os.SEEK_END)
            fh.seek(max(16, size - _ULOG_TAIL_BYTES))
            tail = fh.read()
    except OSError:
        return None
    if len(header) < 16 or not header.startswith(ULOG_MAGIC):
        return None
    start_us = struct.unpack_from("<Q", header, 8)[0]

    # The tail starts in the middle of a message. The right offset is the one from which every
    # message is valid up to the end of the file; the last message may be cut off by a power loss.
    for offset in range(min(_ULOG_MAX_MESSAGE, len(tail))):
        pos, count, last_us = offset, 0, 0
        while pos + 3 <= len(tail):
            msg_size, msg_type = struct.unpack_from("<HB", tail, pos)
            if msg_type not in _ULOG_TYPES or msg_size == 0:
                break
            if msg_type == ord("D") and msg_size >= 10 and pos + 13 <= len(tail):
                # Messages are not in time order: a rarely updated topic carries an old time.
                last_us = max(last_us, struct.unpack_from("<Q", tail, pos + 5)[0])
                if last_us > start_us + _MAX_FLIGHT_US:
                    break
            pos += 3 + msg_size
            count += 1
        else:
            if count >= _ULOG_MIN_CHAIN and last_us >= start_us:
                return start_us, last_us
    return None


def _mcap_window(path: Path) -> tuple[float, float] | None:
    """First and last message time from the MCAP summary's Statistics record."""
    try:
        with path.open("rb") as fh:
            size = fh.seek(0, os.SEEK_END)
            footer_at = size - 8 - MCAP_FOOTER.size
            if footer_at < 8:
                return None
            fh.seek(footer_at)
            opcode, length, summary_at, _, _ = MCAP_FOOTER.unpack(fh.read(MCAP_FOOTER.size))
            if opcode != 0x02 or length != 20 or not 8 <= summary_at < footer_at:
                return None
            pos = summary_at
            while pos + 9 <= footer_at:
                fh.seek(pos)
                opcode, length = struct.unpack("<BQ", fh.read(9))
                if opcode == 0x0B and length >= 42:
                    start_ns, end_ns = struct.unpack_from("<QQ", fh.read(42), 26)
                    # Small values are simulation time, which says nothing about the wall clock.
                    if start_ns > 1e17 and end_ns >= start_ns:
                        return start_ns / 1e9, end_ns / 1e9
                    return None
                pos += 9 + length
    except (OSError, struct.error):
        return None
    return None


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
        # A split bag has one metadata.yaml for all its files, so the file's own times come first.
        window = _mcap_window(path)
        if window is not None:
            return window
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
