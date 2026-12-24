"""Program logs. All logs in here are made up."""

from __future__ import annotations

import json
import os
import shutil
import sqlite3
import struct
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import pytest

import fa_sync.program_logs as program_logs
from fa_sync.cli import main
from fa_sync.client import ApiSink, SinkError
from fa_sync.config import (
    AgentConfig,
    Config,
    ConfigError,
    LogSource,
    NotifyConfig,
    PairingConfig,
    ProgramLogsConfig,
    RetryConfig,
    SinkConfig,
    WatchConfig,
    load_config,
)
from fa_sync.daemon import SyncEngine
from fa_sync.linetime import line_time
from fa_sync.metadata import ULOG_MAGIC, ulog_window
from fa_sync.program_logs import collect
from fa_sync.queue import UploadQueue
from fa_sync.redact import Redactor, remove_secrets
from test_client_and_e2e import _parse_multipart, _start_mock_server, _write_mcap

NOON = datetime(2026, 5, 4, 12, 0, tzinfo=timezone.utc).timestamp()


def iso(at: float) -> str:
    return datetime.fromtimestamp(at, tz=timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def message(kind: str, payload: bytes) -> bytes:
    return struct.pack("<HB", len(payload), ord(kind)) + payload


def ulog(path: Path, seconds: int, ended_at: float, gps_end: float | None = None) -> Path:
    """A log whose file was last written at ``ended_at``; its GPS may say that it ended earlier."""
    boot = 5_000_000
    out = ULOG_MAGIC + b"\x01" + struct.pack("<Q", boot)
    out += message("F", b"sensor_gps:uint64_t timestamp;uint64_t time_utc_usec;int32_t lat;")
    out += message("A", b"\x00" + struct.pack("<H", 7) + b"sensor_gps")
    for i in range(seconds * 10 + 1):
        at = boot + i * 100_000
        out += message("D", struct.pack("<HQ", 3, at) + b"D\x00\x05" * 10)
        if gps_end is not None and i % 10 == 5:
            utc = int((gps_end - seconds) * 1e6) + i * 100_000
            out += message("D", struct.pack("<HQQi", 7, at, utc, 1))
    path.write_bytes(out + b"")
    os.utime(path, (ended_at, ended_at))
    return path


def write_log(path: Path, first: float, last: float, text: str = "[INFO] [planner]: step") -> Path:
    path.parent.mkdir(parents=True, exist_ok=True)
    lines = [f"[{at}.250000000] {text} {at}" for at in range(int(first), int(last))]
    path.write_text("\n".join(lines) + "\n", encoding="utf-8")
    os.utime(path, (last, last))
    return path


def path_source(path: Path) -> tuple[LogSource, ...]:
    return (LogSource("path", str(path)),)


def tool(folder: Path, name: str, script: str, monkeypatch: pytest.MonkeyPatch) -> None:
    """A stand-in for docker or journalctl."""
    folder.mkdir(exist_ok=True)
    program = folder / name
    program.write_text(f"#!/bin/sh\n{script}\n", encoding="utf-8")
    program.chmod(0o755)
    monkeypatch.setenv("PATH", f"{folder}:/usr/bin:/bin")


# --- When the flight was ---


def test_a_log_copied_later_is_dated_by_its_gps(tmp_path: Path) -> None:
    copied = ulog(tmp_path / "a.ulg", 60, ended_at=NOON + 86_400, gps_end=NOON)
    start, end, known = ulog_window(copied)
    assert known
    assert (start, end) == pytest.approx((NOON - 60, NOON), abs=0.01)


def test_a_log_written_here_keeps_this_computers_clock(tmp_path: Path) -> None:
    # Without a battery-backed clock the computer can be far behind; its programs' logs are too.
    for gps_end in (None, NOON + 5, NOON + 86_400):
        written = ulog(tmp_path / "a.ulg", 60, ended_at=NOON, gps_end=gps_end)
        assert ulog_window(written) == pytest.approx((NOON - 60, NOON, True), abs=0.01)


def test_a_log_without_messages_has_no_known_window(tmp_path: Path) -> None:
    path = tmp_path / "a.ulg"
    path.write_bytes(ULOG_MAGIC + b"\x01" + struct.pack("<Q", 0) + b"\x00" * 9000)
    assert ulog_window(path)[2] is False


# --- Times ---


@pytest.mark.parametrize(
    "line",
    [
        "[INFO] [1777896000.500000000] [planner]: go",
        "[planner-1] [INFO] [1777896000.500000000] [planner]: go",
        "1777896000.500 [INFO] [launch]: go",
        "2026-05-04T12:00:00.500000000Z [INFO] go",
        "2026-05-04T14:00:00.500000+0200 host planner[12]: go",
        "2026-05-04T05:30:00,500-06:30 go",
        '{"time": "2026-05-04 12:00:00.5Z", "msg": "go"}',
        "planner  | 1777896000500 go",
    ],
)
def test_line_times(line: str) -> None:
    at = line_time(line)
    assert at is not None and at.has_zone
    assert at.seconds == pytest.approx(NOON + 0.5)


@pytest.mark.parametrize(
    "line",
    ["", "Traceback (most recent call last):", "[INFO] [12.5] [planner]: simulated time",
     "-" * 5000,
     "2026-99-04T12:00:00Z", "the model was trained on 2026-05-04 12:00:00", "id 17778960001"],
)  # fmt: skip
def test_lines_without_a_time(line: str) -> None:
    assert line_time(line) is None


# --- Files ---


def test_only_the_flights_part_of_a_file_is_taken(tmp_path: Path) -> None:
    source = tmp_path / "ros"
    log = write_log(source / "run-1" / "launch.log", NOON - 1000, NOON + 1000)
    text = log.read_text(encoding="utf-8").splitlines()
    text.insert(1000, "Traceback (most recent call last):\n  File x")  # belongs to the line before
    text.insert(10, "an old line without a time")
    log.write_text("\n".join(text), encoding="utf-8")
    write_log(source / "run-1" / "old.log", NOON - 1000, NOON - 500)
    write_log(source / ".hidden" / "a.log", NOON - 10, NOON + 10)
    (source / "notes.md").write_text(f"{iso(NOON)} not a log", encoding="utf-8")
    (source / "latest.log").symlink_to(log)

    found = collect(path_source(source), NOON - 5, NOON + 5, tmp_path / "out")
    assert found.problems == []
    assert [(item.path.name, item.lines) for item in found.logs] == [("run-1_launch.log", 12)]
    kept = found.logs[0].path.read_text(encoding="utf-8").splitlines()
    assert "Traceback (most recent call last):" in kept
    assert kept[0].startswith(f"[{int(NOON) - 5}.") and kept[-1].startswith(f"[{int(NOON) + 4}.")
    assert (tmp_path / "out").stat().st_mode & 0o077 == 0
    assert found.logs[0].path.stat().st_mode & 0o077 == 0


@pytest.mark.parametrize("zone", ["UTC", "Asia/Kolkata", "America/Denver"])
@pytest.mark.parametrize("writes_utc", [True, False])
def test_times_without_a_zone(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, zone: str, writes_utc: bool
) -> None:
    monkeypatch.setenv("TZ", zone)
    time.tzset()
    try:
        path = tmp_path / "a.log"
        lines = []
        for at in range(int(NOON) - 40_000, int(NOON) + 10, 10):
            shown = datetime.fromtimestamp(at, tz=timezone.utc if writes_utc else None)
            lines.append(f"{shown:%Y-%m-%d %H:%M:%S},000 INFO real={at}")
        path.write_text("\n".join(lines), encoding="utf-8")
        os.utime(path, (NOON + 1, NOON + 1))
        found = collect(path_source(path), NOON - 100, NOON, tmp_path / "out")
        kept = found.logs[0].path.read_text(encoding="utf-8").splitlines()
        assert [int(line.split("real=")[1]) for line in kept] == list(
            range(int(NOON) - 100, int(NOON) + 1, 10)
        )
    finally:
        monkeypatch.undo()
        time.tzset()


def test_a_very_large_file_is_searched_not_read(tmp_path: Path) -> None:
    path = tmp_path / "a.log"
    padding = "x" * 1000
    with path.open("w", encoding="utf-8") as out:
        for at in range(200_000):
            out.write(f"[{int(NOON) + at}.0] [INFO] {padding}\n")
    begin = time.monotonic()
    found = collect(path_source(path), NOON + 150_000, NOON + 150_100, tmp_path / "out")
    assert time.monotonic() - begin < 2.0  # the file has 200 MB
    kept = found.logs[0].path.read_text(encoding="utf-8").splitlines()
    assert len(kept) == 101
    assert kept[0].startswith(f"[{int(NOON) + 150_000}.0]")


def test_too_much_text_keeps_the_end_of_the_flight(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(program_logs, "MAX_FILE_BYTES", 1000)
    write_log(tmp_path / "a.log", NOON, NOON + 100)
    found = collect(path_source(tmp_path / "a.log"), NOON, NOON + 100, tmp_path / "out")
    assert found.logs[0].cut and found.logs[0].size <= 1000
    assert f"step {int(NOON) + 99}\n" in found.logs[0].path.read_text(encoding="utf-8")


def test_a_line_without_an_end_is_cut(tmp_path: Path) -> None:
    path = tmp_path / "a.log"
    path.write_text(f"{iso(NOON)} {'y' * 300_000}\n{iso(NOON)} next\n", encoding="utf-8")
    found = collect(path_source(path), NOON, NOON + 1, tmp_path / "out")
    assert found.logs[0].lines == 2
    assert found.logs[0].size < 21_000


def test_files_over_the_limit_are_named(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(program_logs, "MAX_FILES", 2)
    for name in ("a", "b", "launch", "c"):
        write_log(tmp_path / "logs" / f"{name}.log", NOON, NOON + 10)
    found = collect(path_source(tmp_path / "logs"), NOON, NOON + 5, tmp_path / "out")
    assert found.logs[0].path.name == "launch.log" and len(found.logs) == 2
    assert "2 files left out" in found.problems[0]


def test_sources_that_cannot_be_read_are_named_and_the_rest_is_taken(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("PATH", str(tmp_path))  # neither docker nor journalctl
    folder = tmp_path / "logs"
    write_log(folder / "good.log", NOON, NOON + 10)
    (folder / "binary.log").write_bytes(b"\x00\x01" * 100)
    (folder / "timeless.log").write_text("starting\nstarted\n", encoding="utf-8")
    locked = write_log(folder / "locked.log", NOON, NOON + 10)
    locked.chmod(0)
    quiet = write_log(tmp_path / "quiet.log", NOON - 600, NOON - 500)
    os.utime(quiet, (NOON + 5, NOON + 5))
    sources = (
        LogSource("docker", "autonomy"),
        LogSource("service", "planner"),
        *path_source(tmp_path / "missing"),
        *path_source(folder),
        *path_source(quiet),
    )
    found = collect(sources, NOON, NOON + 5, tmp_path / "out")
    assert [item.path.name for item in found.logs] == ["good.log"]
    said = "\n".join(found.problems)
    for part in (
        "docker:autonomy: docker is not installed",
        "service:planner: journalctl is not installed",
        "missing: no such file",
        "binary.log: not a text file",
        "timeless.log: its lines have no date and time",
        "quiet.log: nothing logged during the flight",
    ):
        assert part in said
    if os.geteuid() != 0:
        assert "locked.log" in said and "Permission denied" in said


# --- Docker and systemd ---


def test_docker_and_systemd(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    bin_dir = tmp_path / "bin"
    tool(
        bin_dir,
        "docker",
        f'echo "$@" > {tmp_path}/docker-args\n'
        "echo '2026-05-04T12:00:01.000000000Z Armed'\n"
        "echo '2026-05-04T12:00:02.000000000Z token=abc123' >&2",
        monkeypatch,
    )
    tool(
        bin_dir,
        "journalctl",
        f'echo "$@" > {tmp_path}/journal-args\n'
        "echo '-- Journal begins at Mon 2026-05-04. --'\n"
        "echo '2026-05-04T12:00:01.000000+0000 pi planner[9]: waiting'",
        monkeypatch,
    )
    sources = (LogSource("docker", "autonomy"), LogSource("service", "autonomy"))
    found = collect(sources, NOON - 1.5, NOON + 5, tmp_path / "out")
    assert found.problems == []
    docker, journal = found.logs
    assert (docker.path.name, journal.path.name) == ("autonomy.log", "autonomy-2.log")
    assert docker.path.read_text(encoding="utf-8").splitlines() == [
        "2026-05-04T12:00:01.000000000Z Armed",
        "2026-05-04T12:00:02.000000000Z token=[removed]",
    ]
    assert docker.secrets_removed == 1
    assert journal.path.read_text(encoding="utf-8").count("\n") == 1
    assert (tmp_path / "docker-args").read_text(encoding="utf-8").split() == [
        "logs", "--timestamps", "--since", f"{NOON - 1.5:.3f}", "--until", f"{NOON + 5:.3f}",
        "autonomy",
    ]  # fmt: skip
    assert f"--since @{int(NOON) - 2}" in (tmp_path / "journal-args").read_text(encoding="utf-8")


def test_docker_and_systemd_say_what_is_wrong(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    bin_dir = tmp_path / "bin"
    tool(bin_dir, "docker", "echo 'Error: No such container: autonomy' >&2; exit 1", monkeypatch)
    hint = "Hint: You are currently not seeing messages from other users and the system."
    tool(bin_dir, "journalctl", f"echo '{hint}' >&2; echo '-- No entries --'", monkeypatch)
    sources = (LogSource("docker", "autonomy"), LogSource("service", "planner"))
    found = collect(sources, NOON, NOON + 5, tmp_path / "out")
    assert found.logs == []
    assert found.problems == [
        "docker:autonomy: Error: No such container: autonomy",
        f"service:planner: {hint}",
    ]


@pytest.mark.parametrize("script", ["exec sleep 30", "sleep 30; echo a child holds the output"])
def test_a_command_that_hangs_is_stopped(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, script: str
) -> None:
    monkeypatch.setattr(program_logs, "SOURCE_TIMEOUT_SEC", 0.3)
    tool(tmp_path / "bin", "docker", script, monkeypatch)
    begin = time.monotonic()
    found = collect((LogSource("docker", "a"),), NOON, NOON + 5, tmp_path / "out")
    assert time.monotonic() - begin < 5
    assert "took more than" in found.problems[0]


def test_files_that_take_too_long_are_left(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    write_log(tmp_path / "logs" / "a.log", NOON, NOON + 50)
    monkeypatch.setattr(program_logs, "SOURCE_TIMEOUT_SEC", -1.0)
    for source in (tmp_path / "logs", tmp_path / "logs" / "a.log"):
        found = collect(path_source(source), NOON, NOON + 5, tmp_path / "out")
        assert found.logs == [] and "took more than" in found.problems[0]


def test_a_log_that_begins_after_the_flight_is_not_called_silent(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    # Like docker: nothing in the time asked for, and otherwise everything there is.
    script = f'case "$*" in *--since*) ;; *) echo "{iso(NOON + 900)} up"; sleep 30;; esac'
    tool(tmp_path / "bin", "docker", script, monkeypatch)
    tool(
        tmp_path / "bin",
        "journalctl",
        script.replace(iso(NOON + 900), iso(NOON - 900)),
        monkeypatch,
    )
    write_log(tmp_path / "logs" / "a.log", NOON + 900, NOON + 950)
    sources = (LogSource("docker", "a"), LogSource("service", "b"), *path_source(tmp_path / "logs"))
    begin = time.monotonic()
    said = collect(sources, NOON, NOON + 5, tmp_path / "out").problems
    assert time.monotonic() - begin < 5
    assert [what.split(": ")[1] for what in said] == [
        "its log does not reach back to the flight",
        "nothing logged during the flight",
        "its log does not reach back to the flight",
    ]


# --- Secrets ---


@pytest.mark.parametrize(
    "text",
    [
        "password=hunter2x", 'login {"api_key": "hunter2x", "user": "a"}', "PASSWORD: hunter2x",
        "connect rtsp://admin:hunter2x@10.0.0.2/stream", "Authorization: Bearer hunter2xhunter2x",
        "run --token hunter2x now", "Set-Cookie: session=hunter2x", "pass\x1b[31mword=hunter2x",
        "key fi_hunter2xhunter2xhunter2x", "AWS_SECRET_ACCESS_KEY=hunter2x",
        "Authorization: ApiKey hunter2x", "Authorization: Digest user=a, response=hunter2x",
        'password="hunter2x cut her', 'password="ab\\"hunter2x"', "password=ab,hunter2x",
        r'{\"password\": \"hunter2x\"}', "postgres://u:p@hunter2x@host/db", "https://hunter2x@host/a",
        "GET /a?b=1&X-Amz-Signature=hunter2x", "GET /a?key=hunter2x", "AccountKey=hunter2x==",
        "password is hunter2x", "Password for bob: hunter2x", "sshpass -p hunter2x ssh a",
        "{'tokens': ['hunter2x', 'b']}", "x-auth: hunter2x", "password => hunter2x",
        'password: str = "hunter2x"', "got token hunter2xhunter2xhunter2x",
        "sk_live_hunter2xhunter2x",
    ],
)  # fmt: skip
def test_secrets_are_removed(text: str) -> None:
    assert "hunter2x" not in remove_secrets(text)
    assert "[removed]" in remove_secrets(text)


def test_private_keys_are_removed_and_ordinary_lines_stay() -> None:
    redactor = Redactor()
    key = ["-----BEGIN RSA PRIVATE KEY-----", "MIIEsecret", "-----END RSA PRIVATE KEY-----"]
    assert "MIIE" not in "".join(redactor.clean(line) for line in key)
    assert redactor.removed == 3
    for ordinary in (
        "[INFO] passing waypoint 3, compass: ok, keyframe=12, token=None",
        "password is wrong for user a",
        "GET /flights?limit=3&key_only",
        "sha256 9f86d081884c7d659a2feaa0c55ad015a3bf4f1b2b0b822cd15d6c15b0f00a08",
    ):
        assert redactor.clean(ordinary) == ordinary
    assert redactor.removed == 3


def test_a_private_key_that_is_not_whole() -> None:
    line = "MIIEvQIBADANBgkqhkiG9w0BAQEFAASCBKcwggSjAgEAAoIBAQC7VJTUt9Us8cKj"
    assert Redactor().clean(f"2026-05-04T12:00:00Z {line}") == "2026-05-04T12:00:00Z [removed]"
    redactor = Redactor()  # its end never comes, but the rest of the log must
    lines = ["-----BEGIN PRIVATE KEY-----", *["step"] * 200]
    assert [redactor.clean(line) for line in lines][-1] == "step"


# --- Configuration ---


def config_file(tmp_path: Path, more: str) -> Path:
    path = tmp_path / "config.toml"
    (tmp_path / "px4").mkdir(exist_ok=True)
    path.write_text(
        f'[agent]\nstate_db = "{tmp_path}/q.db"\n[sink]\nmode = "dry_run"\ndry_run_dir = "dry"\n'
        f'[watch]\npx4_dirs = ["px4"]\nsettle_sec = 0.0\n{more}',
        encoding="utf-8",
    )
    return path


def test_sources_are_read_from_the_config(tmp_path: Path) -> None:
    assert load_config(config_file(tmp_path, "")).program_logs.sources == ()  # off by default
    more = '[program_logs]\nsources = ["docker:my-app_1", "service:px4@1.service", "logs"]\n'
    cfg = load_config(config_file(tmp_path, more))
    assert [str(source) for source in cfg.program_logs.sources] == [
        "docker:my-app_1", "service:px4@1.service", str((tmp_path / "logs").resolve()),
    ]  # fmt: skip


@pytest.mark.parametrize(
    "more",
    [
        '[program_logs]\nsources = ["docker:--help"]', '[program_logs]\nsources = ["podman:x"]',
        '[program_logs]\nsources = ["docker:"]', '[program_logs]\nsources = [""]',
        '[program_logs]\npad_after_sec = -1.0',
    ],
)  # fmt: skip
def test_wrong_settings_are_refused(tmp_path: Path, more: str) -> None:
    with pytest.raises(ConfigError):
        load_config(config_file(tmp_path, more))


# --- From the flight to the server ---


class Server:
    """The mock server of the other tests, with the routes that take logs."""

    def __init__(self, knows_new_fields: bool = True) -> None:
        self.knows = knows_new_fields
        self.http, self.state, self.url = _start_mock_server()
        self.logs: list[dict[str, bytes]] = []
        self.refuse: dict[str, int] = {}
        self.busy = 0
        original = self.http.RequestHandlerClass
        server = self

        class Handler(original):  # type: ignore[misc, valid-type]
            def _read_body(self) -> bytes:
                self.body = super()._read_body()
                return self.body

            def do_POST(self) -> None:
                if self.path.endswith("/companion"):
                    self._read_body()
                    if b'name="logs"' in self.body:
                        return self._logs()
                    self._read_body = lambda: self.body  # type: ignore[method-assign]
                super().do_POST()

            def _logs(self) -> None:
                files = _parse_multipart(self.headers["Content-Type"], self.body)[1]
                if server.busy:
                    server.busy -= 1
                    return self._send_json(409, {"error": {"code": "flight_not_ready"}})
                refused = [server.refuse[name] for name in files if name in server.refuse]
                if refused or not server.knows:
                    return self._send_json(refused[0] if refused else 422, {"error": "refused"})
                server.logs.append(files)
                self._send_json(200, {"attached": False})

        self.http.RequestHandlerClass = Handler

    def __enter__(self) -> Server:
        return self

    def __exit__(self, *_: object) -> None:
        self.http.shutdown()


def engine_for(tmp_path: Path, url: str, state_db: str = "q.db", **more: Any) -> SyncEngine:
    (tmp_path / "px4").mkdir(exist_ok=True)
    more.setdefault(
        "program_logs",
        ProgramLogsConfig(path_source(tmp_path / "logs"), pad_before_sec=5, pad_after_sec=5),
    )
    sink = SinkConfig(base_url=url, poll_interval_sec=0.02, wait_for_ready=False)
    return SyncEngine(
        Config(
            agent=AgentConfig(state_db=tmp_path / "state" / state_db),
            sink=more.pop("sink", sink),
            watch=WatchConfig(
                px4_dirs=(tmp_path / "px4",),
                companion_dirs=more.pop("companion_dirs", ()),
                settle_sec=0.0,
            ),
            pairing=PairingConfig(grace_wait_sec=0.0),
            retry=RetryConfig(initial_backoff_sec=0.01, max_backoff_sec=0.01, jitter_ratio=0),
            notify=NotifyConfig(print_report_url=False),
            **more,
        )
    )


@pytest.mark.parametrize("presigned", [False, True])
def test_logs_are_sent_with_the_flight(tmp_path: Path, presigned: bool) -> None:
    write_log(tmp_path / "logs" / "a.log", NOON - 500, NOON + 500, "password=hunter2x")
    with Server() as server:
        sink = SinkConfig(
            base_url=server.url,
            poll_interval_sec=0.02,
            presign_threshold_mb=0.0001 if presigned else 95,
        )
        engine = engine_for(tmp_path, server.url, sink=sink)
        ulog(tmp_path / "px4" / "f.ulg", 20, ended_at=NOON)
        assert engine.run_once()["completed"] == 1
        job = engine.queue.list_recent(1)[0]
        assert (job.status, job.logs_status) == ("done", "attached")
        text = server.logs[0]["a.log"].decode()
        assert "hunter2x" not in text and text.count("\n") == 30  # 20 s and 5 s on both sides
        assert (
            list((tmp_path / "state" / "q.db-program-logs").iterdir()) == []
        )  # nothing stays behind
        engine.close()


def test_an_old_server_still_gets_the_flight(
    tmp_path: Path, caplog: pytest.LogCaptureFixture
) -> None:
    write_log(tmp_path / "logs" / "a.log", NOON - 50, NOON + 50)
    write_log(tmp_path / "logs" / "b.log", NOON - 50, NOON + 50)
    with Server(knows_new_fields=False) as server:
        engine = engine_for(tmp_path, server.url)
        ulog(tmp_path / "px4" / "f.ulg", 20, ended_at=NOON)
        assert engine.run_once()["completed"] == 1
        assert engine.queue.list_recent(1)[0].logs_status == "refused"
        assert caplog.text.count("did not take these program logs") == 1
        engine.close()


def test_one_refused_log_does_not_cost_the_others(tmp_path: Path) -> None:
    write_log(tmp_path / "logs" / "a.log", NOON - 50, NOON + 50)
    write_log(tmp_path / "logs" / "b.log", NOON - 50, NOON + 50)
    with Server() as server:
        server.refuse = {"a.log": 422}
        engine = engine_for(tmp_path, server.url)
        ulog(tmp_path / "px4" / "f.ulg", 20, ended_at=NOON)
        assert engine.run_once()["completed"] == 1
        assert [list(files) for files in server.logs] == [["b.log"]]
        engine.close()


def test_logs_survive_an_outage_and_a_restart(tmp_path: Path) -> None:
    log = write_log(tmp_path / "logs" / "a.log", NOON - 50, NOON + 50)
    companions = tmp_path / "comp"
    companions.mkdir()
    bag = _write_mcap(companions / "bag.mcap")
    os.utime(bag, (NOON, NOON))
    with Server() as server:
        server.state.outage = True
        engine = engine_for(tmp_path, server.url, companion_dirs=(companions,))
        ulog(tmp_path / "px4" / "f.ulg", 20, ended_at=NOON)
        assert engine.run_once()["completed"] == 0
        engine.close()
        log.unlink()  # as when the container is gone

        server.state.outage = False
        server.busy = 1  # the server is still loading the flight's data
        engine = engine_for(tmp_path, server.url, companion_dirs=(companions,))
        time.sleep(0.02)
        assert engine.run_once()["completed"] == 0
        assert engine.queue.list_recent(1)[0].status == "uploading_logs"
        time.sleep(0.02)
        assert engine.run_once()["completed"] == 1
        job = engine.queue.list_recent(1)[0]
        assert (job.logs_status, len(server.logs), len(server.state.flights)) == ("attached", 1, 1)
        engine.close()


def test_a_flight_without_a_known_time_is_sent_without_logs(
    tmp_path: Path, caplog: pytest.LogCaptureFixture
) -> None:
    write_log(tmp_path / "logs" / "a.log", NOON - 50, NOON + 50)
    with Server() as server:
        engine = engine_for(tmp_path, server.url)
        (tmp_path / "px4" / "f.ulg").write_bytes(ULOG_MAGIC + b"\x01" + b"\x00" * 9000)
        assert engine.run_once()["completed"] == 1
        assert server.logs == [] and "does not show when the flight was" in caplog.text
        engine.close()


def test_a_flight_waits_until_its_logs_are_complete(tmp_path: Path) -> None:
    write_log(tmp_path / "logs" / "a.log", time.time() - 50, time.time() + 50)
    with Server() as server:
        logs = ProgramLogsConfig(path_source(tmp_path / "logs"), pad_after_sec=1.0)
        engine = engine_for(tmp_path, server.url, program_logs=logs)
        ulog(tmp_path / "px4" / "f.ulg", 20, ended_at=time.time())
        assert engine.run_once()["deferred"] == 1
        assert engine.run_until_settled()["completed"] == 1
        assert len(server.logs) == 1
        engine.close()


def test_logs_that_cannot_be_collected_do_not_stop_the_flight(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(program_logs, "MIN_FREE_BYTES", 2**70)  # as if the disk were full
    with Server() as server:
        engine = engine_for(tmp_path, server.url)
        ulog(tmp_path / "px4" / "f.ulg", 20, ended_at=NOON)
        assert engine.run_once()["completed"] == 1
        assert engine.queue.list_recent(1)[0].logs_status == "none"
        assert list((tmp_path / "state" / "q.db-program-logs").iterdir()) == []
        engine.close()


def test_a_dry_run_beside_the_service_leaves_its_logs(tmp_path: Path) -> None:
    write_log(tmp_path / "logs" / "a.log", NOON - 500, NOON + 500)
    (tmp_path / "px4").mkdir()
    ulog(tmp_path / "px4" / "f.ulg", 20, ended_at=NOON)
    with Server() as server:
        service = engine_for(tmp_path, server.url)
        service._enqueue_settled(time.monotonic())
        dry = SinkConfig(mode="dry_run", dry_run_dir=tmp_path / "dry")
        preview = engine_for(tmp_path, server.url, sink=dry, state_db="preview.db")
        assert preview.run_once()["completed"] == 1
        preview.close()
        assert service.run_once()["completed"] == 1
        assert service.queue.list_recent(1)[0].logs_status == "attached"
        service.close()


def test_logs_that_are_gone_are_warned_about(
    tmp_path: Path, caplog: pytest.LogCaptureFixture
) -> None:
    write_log(tmp_path / "logs" / "a.log", NOON - 500, NOON + 500)
    (tmp_path / "px4").mkdir()
    ulog(tmp_path / "px4" / "f.ulg", 20, ended_at=NOON)
    with Server() as server:
        engine = engine_for(tmp_path, server.url)
        engine._enqueue_settled(time.monotonic())
        shutil.rmtree(tmp_path / "state" / "q.db-program-logs")
        with caplog.at_level("WARNING"):
            assert engine.run_once()["completed"] == 1
        assert engine.queue.list_recent(1)[0].logs_status == "lost"
        assert "program logs are gone" in caplog.text
        engine.close()


def test_a_wrong_key_keeps_the_logs_for_later(tmp_path: Path) -> None:
    log = write_log(tmp_path / "a.log", NOON, NOON + 5)
    with Server() as server:
        server.refuse = {"a.log": 401}
        sink = ApiSink(SinkConfig(base_url=server.url), PairingConfig())
        with pytest.raises(SinkError) as error:
            sink.upload_program_logs("flt-1", [log])
        assert error.value.retryable


def test_a_queue_of_the_previous_version_is_opened(tmp_path: Path) -> None:
    path = tmp_path / "q.db"
    with UploadQueue(path) as queue:
        queue.enqueue(
            ulog_sha256="a", ulog_path="f.ulg", companion_path=None, companion_sha256=None,
            pairing_status="disabled", manifest={"pairing": {"ulog_window_utc": ["x", iso(NOON)]}},
        )  # fmt: skip
    connection = sqlite3.connect(path)
    connection.execute("ALTER TABLE uploads DROP COLUMN logs_status")
    connection.commit()
    connection.close()
    for _ in range(2):
        with UploadQueue(path) as queue:
            job = queue.claim_due()[0]
            assert job.logs_status == "none"


def test_inspect_and_dry_run_show_what_would_be_sent(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    write_log(tmp_path / "logs" / "a.log", NOON - 500, NOON + 500, "token=hunter2x")
    more = '[program_logs]\nsources = ["logs"]\n'
    path = config_file(tmp_path, more)
    ulog(tmp_path / "px4" / "f.ulg", 20, ended_at=NOON)

    assert main(["inspect", "--config", str(path)]) == 0
    newest = json.loads(capsys.readouterr().out)["newest_flight"]
    assert newest["problems"] == []
    assert newest["program_logs"][0]["secrets_removed"] == newest["program_logs"][0]["lines"] == 110

    assert main(["once", "--config", str(path)]) == 0
    (bundle,) = (tmp_path / "dry").iterdir()
    assert "hunter2x" not in (bundle / "program_logs" / "a.log").read_text(encoding="utf-8")
    capsys.readouterr()
    assert main(["status", "--config", str(path), "--json"]) == 0
    recent = json.loads(capsys.readouterr().out)["recent"][0]
    assert recent["program_logs_status"] == "attached"
