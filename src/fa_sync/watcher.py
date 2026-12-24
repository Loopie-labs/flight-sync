"""Directory watching, stability tracking, open-writer checks, and format checks."""

from __future__ import annotations

import fnmatch
import json
import logging
import os
import shutil
import subprocess
import sys
import time
from dataclasses import dataclass
from pathlib import Path

from .config import WatchConfig
from .metadata import ULOG_MAGIC, extract_companion_window, ulog_window

log = logging.getLogger("fa_sync.watcher")

MCAP_MAGIC = b"\x89MCAP0\r\n"
_COMPANION_EXTS = frozenset({".mcap", ".jsonl", ".ndjson"})


@dataclass
class FileCandidate:
    """Represents a completed, validated log file ready for pairing/upload."""

    path: Path
    kind: str  # "ulog" | "mcap" | "jsonl"
    size: int
    mtime_ns: int
    first_seen_mono: float
    last_change_mono: float
    settled_at_mono: float
    start_ts: float
    end_ts: float
    window_known: bool = True  # False: only the file's dates, not the flight's


@dataclass
class _SeenFile:
    size: int
    mtime_ns: int
    first_seen_mono: float
    last_change_mono: float
    settled: FileCandidate | None = None
    reason: str = "settling"


def is_ignored(path: Path, ignore_globs: tuple[str, ...]) -> bool:
    name = path.name
    if name.startswith("."):
        return True
    return any(fnmatch.fnmatch(name, pat) for pat in ignore_globs)


def is_valid_ulog(path: Path, min_bytes: int = 4096) -> bool:
    try:
        st = path.stat()
        if st.st_size < min_bytes:
            return False
        with path.open("rb") as fh:
            return fh.read(len(ULOG_MAGIC)) == ULOG_MAGIC
    except OSError:
        return False


def is_valid_mcap(path: Path) -> bool:
    """Verify both MCAP header and footer magic so unfinalized bags are rejected."""
    try:
        st = path.stat()
        if st.st_size < len(MCAP_MAGIC) * 2:
            return False
        with path.open("rb") as fh:
            header = fh.read(len(MCAP_MAGIC))
            if header != MCAP_MAGIC:
                return False
            fh.seek(-len(MCAP_MAGIC), os.SEEK_END)
            footer = fh.read(len(MCAP_MAGIC))
            return footer == MCAP_MAGIC
    except OSError:
        return False


def is_valid_jsonl(path: Path) -> bool:
    """Verify JSONL file is non-empty and ends with a complete JSON object line."""
    try:
        st = path.stat()
        if st.st_size <= 0:
            return False
        with path.open("rb") as fh:
            fh.seek(max(0, st.st_size - 65536))
            chunk = fh.read().decode("utf-8", errors="strict")
    except (OSError, UnicodeDecodeError):
        return False

    # Reject if last non-empty line is truncated / invalid JSON
    lines = [ln.strip() for ln in chunk.splitlines() if ln.strip()]
    if not lines:
        return False
    try:
        parsed = json.loads(lines[-1])
        return isinstance(parsed, dict)
    except json.JSONDecodeError:
        return False


def _has_open_writer_linux(real_path: str) -> bool:
    proc = Path("/proc")
    if not proc.is_dir():
        return False
    for entry in proc.iterdir():
        if not entry.name.isdigit():
            continue
        fd_dir = entry / "fd"
        try:
            fds = list(fd_dir.iterdir())
        except (PermissionError, FileNotFoundError, OSError):
            continue
        for fd in fds:
            try:
                target = os.readlink(fd)
            except (PermissionError, FileNotFoundError, OSError):
                continue
            if target != real_path:
                continue
            fdinfo = entry / "fdinfo" / fd.name
            try:
                for line in fdinfo.read_text(encoding="ascii", errors="ignore").splitlines():
                    if line.startswith("flags:"):
                        flags = int(line.split(":", 1)[1].strip(), 8)
                        # O_WRONLY (1) or O_RDWR (2)
                        if (flags & 0o3) in (1, 2):
                            return True
                        break
            except (PermissionError, FileNotFoundError, ValueError, OSError):
                continue
    return False


def _has_open_writer_lsof(real_path: str) -> bool:
    if shutil.which("lsof") is None:
        return False
    try:
        res = subprocess.run(
            ["lsof", "-F", "fa", "--", real_path],
            capture_output=True,
            text=True,
            timeout=5,
            check=False,
        )
    except (OSError, subprocess.SubprocessError):
        return False
    if res.returncode not in (0, 1):
        return False
    for line in res.stdout.splitlines():
        if line.startswith("a"):
            mode = line[1:]
            # lsof access modes: r (read), w (write), u (read/write)
            if "w" in mode or "u" in mode:
                return True
    return False


def has_open_writer(path: Path) -> bool:
    """Return True if any accessible process holds path open for writing."""
    real_path = os.path.realpath(path)
    if sys.platform.startswith("linux"):
        return _has_open_writer_linux(real_path)
    return _has_open_writer_lsof(real_path)


def _classify(path: Path) -> str | None:
    ext = path.suffix.lower()
    if ext == ".ulg":
        return "ulog"
    if ext == ".mcap":
        return "mcap"
    if ext in (".jsonl", ".ndjson"):
        return "jsonl"
    return None


def _iter_files(dirs: tuple[Path, ...], recursive: bool) -> list[Path]:
    found: list[Path] = []
    for root in dirs:
        if not root.exists():
            continue
        iterator = root.rglob("*") if recursive else root.iterdir()
        for entry in iterator:
            try:
                if entry.is_file():
                    found.append(entry)
            except OSError:
                continue
    return sorted(set(found))


class DirectoryWatcher:
    """Scans PX4 and companion directories and returns settled, valid files."""

    def __init__(self, cfg: WatchConfig) -> None:
        self._cfg = cfg
        self._seen: dict[str, _SeenFile] = {}

    def _is_valid(self, path: Path, kind: str) -> bool:
        if kind == "ulog":
            return is_valid_ulog(path, min_bytes=self._cfg.min_ulog_bytes)
        if kind == "mcap":
            return is_valid_mcap(path)
        if kind == "jsonl":
            return is_valid_jsonl(path)
        return False

    def scan(
        self, now_mono: float | None = None
    ) -> tuple[list[FileCandidate], list[FileCandidate], dict[str, str]]:
        """Scan configured directories.

        Returns (settled_ulogs, settled_companions, pending_reasons_by_path).
        """
        now = time.monotonic() if now_mono is None else now_mono
        active_keys: set[str] = set()
        ulogs: list[FileCandidate] = []
        companions: list[FileCandidate] = []
        pending: dict[str, str] = {}

        def _process(paths: list[Path], expected_kinds: set[str], out: list[FileCandidate]) -> None:
            for path in paths:
                if is_ignored(path, self._cfg.ignore_globs):
                    continue
                kind = _classify(path)
                if kind not in expected_kinds:
                    continue
                key = os.path.realpath(path)
                active_keys.add(key)
                try:
                    st = path.stat()
                except OSError:
                    continue

                prev = self._seen.get(key)
                if prev is None:
                    prev = _SeenFile(
                        size=st.st_size,
                        mtime_ns=st.st_mtime_ns,
                        first_seen_mono=now,
                        last_change_mono=now,
                    )
                    self._seen[key] = prev
                elif prev.size != st.st_size or prev.mtime_ns != st.st_mtime_ns:
                    prev.size = st.st_size
                    prev.mtime_ns = st.st_mtime_ns
                    prev.last_change_mono = now
                    prev.settled = None
                    prev.reason = "changed"

                if prev.settled is not None:
                    # Checked before and unchanged since. Old logs pile up, so do not reread them.
                    out.append(prev.settled)
                    continue

                stable_for = now - prev.last_change_mono
                if stable_for < self._cfg.settle_sec:
                    prev.reason = f"settling ({stable_for:.1f}/{self._cfg.settle_sec:.1f}s)"
                    pending[str(path)] = prev.reason
                    continue

                if self._cfg.check_open_writers and has_open_writer(path):
                    prev.reason = "open_for_writing"
                    pending[str(path)] = prev.reason
                    continue

                if not self._is_valid(path, kind):
                    prev.reason = f"invalid_or_incomplete_{kind}"
                    pending[str(path)] = prev.reason
                    continue

                prev.reason = "settled"

                start_ts, end_ts, known = (
                    ulog_window(path) if kind == "ulog" else (*extract_companion_window(path), True)
                )
                prev.settled = FileCandidate(
                    path=path,
                    kind=kind,
                    size=st.st_size,
                    mtime_ns=st.st_mtime_ns,
                    first_seen_mono=prev.first_seen_mono,
                    last_change_mono=prev.last_change_mono,
                    settled_at_mono=now,
                    start_ts=start_ts,
                    end_ts=end_ts,
                    window_known=known,
                )
                out.append(prev.settled)

        px4_files = _iter_files(self._cfg.px4_dirs, self._cfg.recursive)
        _process(px4_files, {"ulog"}, ulogs)

        if self._cfg.companion_dirs:
            comp_files = _iter_files(self._cfg.companion_dirs, self._cfg.recursive)
            _process(comp_files, {"mcap", "jsonl"}, companions)

        # Prune vanished paths from state
        for stale in set(self._seen.keys()) - active_keys:
            self._seen.pop(stale, None)

        return ulogs, companions, pending


__all__ = [
    "MCAP_MAGIC",
    "DirectoryWatcher",
    "FileCandidate",
    "has_open_writer",
    "is_ignored",
    "is_valid_jsonl",
    "is_valid_mcap",
    "is_valid_ulog",
]
