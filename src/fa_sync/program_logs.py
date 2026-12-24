"""Text logs of your own programs, cut to the flight and cleaned of likely secrets.

Sources are Docker containers, systemd services, and files or folders of text logs. Nothing here may
stop a flight from being uploaded: a source that cannot be read is reported and left out.
"""

from __future__ import annotations

import os
import re
import shutil
import signal
import subprocess
import tempfile
import threading
import time
from collections import deque
from collections.abc import Iterator
from contextlib import suppress
from dataclasses import dataclass, field
from pathlib import Path
from typing import BinaryIO

from .config import LogSource
from .linetime import LineTime, is_local, line_time, real_time
from .redact import Redactor

# A little below what the server takes: 20 files, 20 MB each and 60 MB together.
MAX_FILES = 20
MAX_FILE_BYTES = 19 * 1024 * 1024
MAX_TOTAL_BYTES = 57 * 1024 * 1024
MAX_LINE_BYTES = 20_000
SOURCE_TIMEOUT_SEC = 60.0
MIN_FREE_BYTES = 500 * 1024 * 1024  # the vehicle needs its disk more than we need the logs

_CHUNK = 64 * 1024
_SEARCH_ABOVE_BYTES = 4 * 1024 * 1024
_PAST_THE_END_SEC = 60.0
_LOG_FILE = re.compile(r"\.(log|txt|out|err)(\.\d+)?$", re.IGNORECASE)


class SourceError(RuntimeError):
    """A source cannot be read; the message says why."""


@dataclass
class CollectedLog:
    source: str
    path: Path
    lines: int
    size: int
    secrets_removed: int
    cut: bool  # too long, so only the end of the flight is in it


@dataclass
class Collected:
    logs: list[CollectedLog] = field(default_factory=list)
    problems: list[str] = field(default_factory=list)


class _Tail:
    """The last lines that fit; the end of a flight is where a problem usually shows."""

    def __init__(self, max_bytes: int) -> None:
        self.lines: deque[bytes] = deque()
        self.cut = False
        self._max = max_bytes
        self._size = 0

    def add(self, line: bytes) -> None:
        self.lines.append(line)
        self._size += len(line) + 1
        while self._size > self._max:
            self._size -= len(self.lines.popleft()) + 1
            self.cut = True


def _lines(stream: BinaryIO) -> Iterator[bytes]:
    """Lines without their end. Only the start of a very long one is kept."""
    while line := stream.readline(MAX_LINE_BYTES):
        rest = line
        while rest and not rest.endswith(b"\n"):
            rest = stream.readline(_CHUNK)
        yield line.rstrip(b"\r\n")


def _time_of(line: bytes) -> LineTime | None:
    return line_time(line[:400].decode("utf-8", "replace"))


# --- Docker and systemd ---


def _run(
    command: list[str], tail: _Tail, *, errors_in_output: bool, first_only: bool = False
) -> tuple[int, str]:
    """Run a command that prints a log. Returns its exit code and its last own message."""
    if shutil.which(command[0]) is None:
        raise SourceError(f"{command[0]} is not installed or not in PATH")
    timed_out = threading.Event()
    with tempfile.TemporaryFile() as errors:
        process = subprocess.Popen(
            command,
            stdin=subprocess.DEVNULL,
            stdout=subprocess.PIPE,
            stderr=subprocess.STDOUT if errors_in_output else errors,
            env={**os.environ, "LC_ALL": "C"},
            start_new_session=True,
        )

        def kill() -> None:
            # With its children: one that lives on would keep the output open, and us waiting.
            with suppress(ProcessLookupError, PermissionError):
                os.killpg(process.pid, signal.SIGKILL)

        def give_up() -> None:
            timed_out.set()
            kill()

        timer = threading.Timer(SOURCE_TIMEOUT_SEC, give_up)
        timer.start()
        said = ""
        try:
            assert process.stdout is not None
            with process.stdout:
                for line in _lines(process.stdout):
                    if _time_of(line) is None:
                        said = line.decode("utf-8", "replace").strip() or said
                    elif first_only:
                        tail.add(line)
                        kill()
                        break
                    if not line.startswith(b"-- "):  # journalctl's own remarks
                        tail.add(line)
            code = process.wait()
        finally:
            timer.cancel()
            if process.poll() is None:
                kill()
                process.wait()
        if timed_out.is_set():
            raise SourceError(f"{command[0]} took more than {SOURCE_TIMEOUT_SEC:.0f} s")
        if not errors_in_output:
            errors.seek(0)
            text = errors.read(_CHUNK).decode("utf-8", "replace")
            said = " ".join(text.split())
    return code, said[:300]


def _docker(name: str, start: float, end: float, tail: _Tail) -> None:
    window = ["--since", f"{start:.3f}", "--until", f"{end:.3f}"]
    # The container's own error output is part of its log.
    code, said = _run(
        ["docker", "logs", "--timestamps", *window, name], tail, errors_in_output=True
    )
    if code != 0:
        raise SourceError(said or f"docker logs ended with code {code}")


def _service(name: str, start: float, end: float, tail: _Tail) -> None:
    window = ["--since", f"@{int(start)}", "--until", f"@{int(end) + 1}"]
    form = ["--output", "short-iso-precise", "--no-pager"]
    code, said = _run(["journalctl", "--unit", name, *window, *form], tail, errors_in_output=False)
    if code != 0 or (said and not tail.lines):  # without the right to read, it only gives a hint
        raise SourceError(said or f"journalctl ended with code {code}")


# --- Files ---


def _in_time(deadline: float) -> None:
    if time.monotonic() > deadline:
        raise SourceError(f"reading it took more than {SOURCE_TIMEOUT_SEC:.0f} s")


def _log_files(path: Path, written_since: float, deadline: float) -> list[Path]:
    """Files that were still written to when the flight began: ROS's launch.log, then the newest."""
    if path.is_file():
        return [path] if path.stat().st_mtime >= written_since else []
    if not path.is_dir():
        raise SourceError("no such file or folder")
    if not os.access(path, os.R_OK | os.X_OK):
        raise SourceError("no permission to read it")
    found: list[tuple[bool, float, Path]] = []
    for folder, folders, names in os.walk(path):  # does not follow links, so nothing comes twice
        _in_time(deadline)
        folders[:] = [name for name in folders if not name.startswith(".")]
        for name in names:
            file = Path(folder) / name
            if name.startswith(".") or not _LOG_FILE.search(name) or file.is_symlink():
                continue
            try:
                written = file.stat().st_mtime
            except OSError:
                continue
            if file.is_file() and written >= written_since:
                found.append((name != "launch.log", -written, file))
    return [file for *_, file in sorted(found)]


def _last_time(stream: BinaryIO, size: int) -> LineTime | None:
    stream.seek(max(0, size - _CHUNK))
    for line in reversed(stream.read(_CHUNK).splitlines()):
        at = _time_of(line)
        if at is not None:
            return at
    return None


def _go_near(stream: BinaryIO, size: int, start: float, local: bool) -> None:
    """Skip most of a large file: its lines are in the order of their times."""
    low, high = 0, size
    while high - low > _SEARCH_ABOVE_BYTES // 4:
        middle = (low + high) // 2
        stream.seek(middle)
        stream.readline(_CHUNK)
        times = (_time_of(line) for line in stream.read(_CHUNK).splitlines()[:-1])
        first = next((at for at in times if at is not None), None)
        if first is not None and real_time(first, local) < start:
            low = middle
        else:
            high = middle
    stream.seek(low)
    if low:
        stream.readline(_CHUNK)


def _file(path: Path, start: float, end: float, tail: _Tail, deadline: float) -> None:
    with path.open("rb") as stream:
        size = os.fstat(stream.fileno()).st_size
        if b"\x00" in stream.read(8192):
            raise SourceError("not a text file")
        last = _last_time(stream, size)
        if last is None:
            if size:
                raise SourceError("its lines have no date and time")
            return
        local = not last.has_zone and is_local(last, path.stat().st_mtime)
        stream.seek(0)
        large = size > _SEARCH_ABOVE_BYTES
        if large:
            _go_near(stream, size, start, local)
        inside = False
        for line in _lines(stream):
            _in_time(deadline)
            at = _time_of(line)
            if at is not None:
                seconds = real_time(at, local)
                inside = start <= seconds <= end
                if large and seconds > end + _PAST_THE_END_SEC:
                    break
            if inside:  # a line without a time belongs to the one before it
                tail.add(line)


# --- All sources of a flight ---


def _begins_after(source: LogSource, files: list[Path], end: float) -> bool:
    """Whether the oldest line there is came after the flight, as when a container was made anew."""
    oldest: list[float] = []
    try:
        if source.kind != "path":
            command = ["docker", "logs", "--timestamps", source.name]
            if source.kind == "service":
                command = ["journalctl", "--unit", source.name, "--output", "short-iso-precise"]
                command.append("--no-pager")
            tail = _Tail(MAX_LINE_BYTES * 2)
            docker = source.kind == "docker"
            _run(command, tail, errors_in_output=docker, first_only=True)
            oldest = [at.seconds for line in tail.lines if (at := _time_of(line)) is not None]
        for file in files:
            with file.open("rb") as stream:
                last = _last_time(stream, os.fstat(stream.fileno()).st_size)
                stream.seek(0)
                times = (_time_of(line) for line in stream.read(_CHUNK).splitlines())
                first = next((at for at in times if at is not None), None)
            if first is not None and last is not None:
                local = not last.has_zone and is_local(last, file.stat().st_mtime)
                oldest.append(real_time(first, local))
    except (SourceError, OSError):
        return False
    return bool(oldest) and min(oldest) > end


def _file_name(wanted: str, used: set[str]) -> str:
    """A name the server keeps as it is. It replaces logs of the same name, so each is used once."""
    name = re.sub(r"[^A-Za-z0-9._-]+", "_", wanted)[-80:].strip("_.") or "program.log"
    stem, dot, end = name.rpartition(".")
    number, unique = 1, name
    while unique in used:
        number += 1
        unique = f"{stem}-{number}{dot}{end}" if stem else f"{name}-{number}"
    used.add(unique)
    return unique


def collect(sources: tuple[LogSource, ...], start: float, end: float, folder: Path) -> Collected:
    """Write what each source logged between two times into ``folder``, which is made anew."""
    result = Collected()
    used: set[str] = set()
    left = MAX_TOTAL_BYTES
    shutil.rmtree(folder, ignore_errors=True)
    folder.mkdir(parents=True, mode=0o700)
    if shutil.disk_usage(folder).free < MIN_FREE_BYTES:
        raise SourceError(f"less than {MIN_FREE_BYTES // 2**20} MB free on the disk")

    def take(source: LogSource, name: str, path: Path | None, deadline: float) -> bool:
        nonlocal left
        tail = _Tail(min(MAX_FILE_BYTES, left))
        if source.kind == "docker":
            _docker(source.name, start, end, tail)
        elif source.kind == "service":
            _service(source.name, start, end, tail)
        elif path is not None:
            _file(path, start, end, tail, deadline)
        if not any(line.strip() for line in tail.lines):
            return False
        redactor = Redactor()
        copy = folder / _file_name(name, used)
        with open(os.open(copy, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600), "wb") as out:
            for line in tail.lines:
                out.write(redactor.clean(line.decode("utf-8", "replace")).encode() + b"\n")
        size = copy.stat().st_size
        left -= size
        log = CollectedLog(str(source), copy, len(tail.lines), size, redactor.removed, tail.cut)
        result.logs.append(log)
        return True

    for source in sources:
        deadline = time.monotonic() + SOURCE_TIMEOUT_SEC
        try:
            if source.kind != "path":
                files = [(f"{source.name}.log", None)]
            else:
                root = Path(source.name)
                files = [
                    (str(file.relative_to(root)) if file != root else file.name, file)
                    for file in _log_files(root, start, deadline)
                ]
        except (SourceError, OSError) as exc:
            result.problems.append(f"{source}: {exc}")
            continue
        found, wrong, skipped = 0, [], 0
        for name, path in files:
            if len(result.logs) >= MAX_FILES or left < _CHUNK:
                skipped += 1
                continue
            try:
                found += take(source, name, path, deadline)
            except (SourceError, OSError) as exc:
                wrong.append(f"{name}: {exc}" if path else str(exc))
        result.problems += [f"{source}: {what}" for what in wrong[:3]]
        if len(wrong) > 3:
            result.problems.append(f"{source}: {len(wrong) - 3} more files could not be used")
        if skipped:
            result.problems.append(
                f"{source}: {skipped} files left out (at most {MAX_FILES} files and "
                f"{MAX_TOTAL_BYTES // 2**20} MB per flight)"
            )
        if not found and not wrong and not skipped:
            late = _begins_after(source, [path for _, path in files if path], end)
            result.problems.append(
                f"{source}: its log does not reach back to the flight"
                if late
                else f"{source}: nothing logged during the flight"
            )
    return result
