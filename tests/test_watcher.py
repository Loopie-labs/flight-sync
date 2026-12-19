from __future__ import annotations

import json
import struct
from pathlib import Path

from fa_sync.config import WatchConfig
from fa_sync.metadata import ULOG_MAGIC, discover_metadata, extract_companion_window
from fa_sync.watcher import (
    MCAP_MAGIC,
    DirectoryWatcher,
    is_ignored,
    is_valid_jsonl,
    is_valid_mcap,
    is_valid_ulog,
)


def make_ulog(path: Path, size: int = 4096, *, ver_sw: str | None = None) -> Path:
    header = ULOG_MAGIC + b"\x01" + struct.pack("<Q", 1_000_000)
    info = b""
    if ver_sw is not None:
        key = f"char[{len(ver_sw)}] ver_sw".encode()
        val = ver_sw.encode()
        payload = bytes([len(key)]) + key + val
        info = struct.pack("<HB", len(payload), ord("I")) + payload
    body = header + info
    if len(body) < size:
        body += b"\x00" * (size - len(body))
    path.write_bytes(body)
    return path


def make_mcap(path: Path, *, finalized: bool = True, payload: bytes = b"bagdata") -> Path:
    data = MCAP_MAGIC + payload + (MCAP_MAGIC if finalized else b"PARTIAL!")
    path.write_bytes(data)
    return path


def test_is_ignored() -> None:
    globs = ("*.tmp", "*.part", "*.active", "*.lock")
    assert is_ignored(Path("a.ulg.tmp"), globs)
    assert is_ignored(Path(".hidden.ulg"), globs)
    assert is_ignored(Path("flight.active"), globs)
    assert not is_ignored(Path("flight.ulg"), globs)


def test_format_validators(tmp_path: Path) -> None:
    good_ulg = make_ulog(tmp_path / "good.ulg", size=4096)
    small_ulg = make_ulog(tmp_path / "small.ulg", size=128)
    bad_ulg = tmp_path / "bad.ulg"
    bad_ulg.write_bytes(b"NOTULOG" + b"\x00" * 5000)

    assert is_valid_ulog(good_ulg, min_bytes=4096)
    assert not is_valid_ulog(small_ulg, min_bytes=4096)
    assert not is_valid_ulog(bad_ulg, min_bytes=4096)

    good_mcap = make_mcap(tmp_path / "good.mcap", finalized=True)
    partial_mcap = make_mcap(tmp_path / "partial.mcap", finalized=False)
    assert is_valid_mcap(good_mcap)
    assert not is_valid_mcap(partial_mcap)

    good_jsonl = tmp_path / "good.jsonl"
    good_jsonl.write_text('{"ts": 1000, "x": 1}\n{"ts": 1002, "x": 2}\n', encoding="utf-8")
    partial_jsonl = tmp_path / "partial.jsonl"
    partial_jsonl.write_text('{"ts": 1000, "x": 1}\n{"ts": 1002, "x": ', encoding="utf-8")
    assert is_valid_jsonl(good_jsonl)
    assert not is_valid_jsonl(partial_jsonl)


def test_watcher_settle_and_open_writer(tmp_path: Path) -> None:
    px4_dir = tmp_path / "px4"
    comp_dir = tmp_path / "comp"
    px4_dir.mkdir()
    comp_dir.mkdir()

    ulg = make_ulog(px4_dir / "flight1.ulg", size=4096)
    mcap = make_mcap(comp_dir / "bag1.mcap", finalized=False)

    cfg = WatchConfig(
        px4_dirs=(px4_dir,),
        companion_dirs=(comp_dir,),
        settle_sec=10.0,
        check_open_writers=True,
        min_ulog_bytes=4096,
    )
    watcher = DirectoryWatcher(cfg)

    # First scan: settling
    u, c, pending = watcher.scan(now_mono=100.0)
    assert u == [] and c == []
    assert "settling" in pending[str(ulg)]

    # File changes before settle completes -> resets timer
    make_ulog(ulg, size=8192)
    u, c, pending = watcher.scan(now_mono=105.0)
    assert u == []
    assert "settling" in pending[str(ulg)]

    # Still settling at 114.0 (changed at 105.0, needs 115.0)
    u, c, pending = watcher.scan(now_mono=114.0)
    assert u == []

    # Open writer blocks settlement even after settle_sec elapsed
    with ulg.open("r+b"):
        u, c, pending = watcher.scan(now_mono=116.0)
        assert u == []
        assert pending[str(ulg)] == "open_for_writing"

    # Once writer closed, ULog settles; unfinalized MCAP is still rejected
    u, c, pending = watcher.scan(now_mono=117.0)
    assert [x.path for x in u] == [ulg]
    assert c == []
    assert pending[str(mcap)] == "invalid_or_incomplete_mcap"

    # Finalize MCAP -> resets settle timer, then settles after 10s
    make_mcap(mcap, finalized=True)
    u, c, pending = watcher.scan(now_mono=120.0)
    assert c == []
    u, c, pending = watcher.scan(now_mono=131.0)
    assert [x.path for x in c] == [mcap]


def test_metadata_and_ros2_yaml_window(tmp_path: Path) -> None:
    ulg = make_ulog(tmp_path / "m.ulg", size=4096, ver_sw="abcdef1234567890")
    meta = discover_metadata("quad-42", ulg)
    assert meta["vehicle_id"] == "quad-42"
    assert meta["git_commit"] == "abcdef123456"

    bag_dir = tmp_path / "rosbag_1"
    bag_dir.mkdir()
    mcap = make_mcap(bag_dir / "rosbag_1_0.mcap", finalized=True)
    (bag_dir / "metadata.yaml").write_text(
        """
rosbag2_bagfile_information:
  duration:
    nanoseconds: 12500000000
  starting_time:
    nanoseconds_since_epoch: 1700000000000000000
""",
        encoding="utf-8",
    )
    t0, t1 = extract_companion_window(mcap)
    assert abs(t0 - 1700000000.0) < 1e-6
    assert abs((t1 - t0) - 12.5) < 1e-6

    jsonl = tmp_path / "comp.jsonl"
    jsonl.write_text(
        json.dumps({"timestamp": "2026-01-01T00:00:00Z", "v": 1})
        + "\n"
        + json.dumps({"timestamp": "2026-01-01T00:01:30Z", "v": 2})
        + "\n",
        encoding="utf-8",
    )
    jt0, jt1 = extract_companion_window(jsonl)
    assert abs((jt1 - jt0) - 90.0) < 1e-6
