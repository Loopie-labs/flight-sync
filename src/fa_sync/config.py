"""Configuration loading and validation for fa-sync."""

from __future__ import annotations

import os
import re
import sys
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

if sys.version_info >= (3, 11):
    import tomllib
else:  # pragma: no cover - exercised on Python 3.10
    import tomli as tomllib


class ConfigError(ValueError):
    """Raised when the configuration file is invalid."""


@dataclass(frozen=True)
class AgentConfig:
    vehicle_id: str = ""
    state_db: Path = Path("~/.local/state/fa-sync/queue.db")
    scan_interval_sec: float = 5.0
    log_format: str = "text"
    log_level: str = "info"


DEFAULT_BASE_URL = "https://api.flightassistant.app"
DEFAULT_APP_URL = "https://flightassistant.app"


@dataclass(frozen=True)
class SinkConfig:
    mode: str = "api"
    base_url: str = DEFAULT_BASE_URL
    app_url: str = ""  # website for report links; known without setting it for the default server
    api_key_env: str = "FA_API_KEY"
    api_key: str = ""
    presign_threshold_mb: float = 95.0
    timeout_sec: float = 60.0
    wait_for_ready: bool = True
    poll_interval_sec: float = 5.0
    poll_timeout_sec: float = 300.0
    dry_run_dir: Path = Path("./dry-run-out")


@dataclass(frozen=True)
class WatchConfig:
    px4_dirs: tuple[Path, ...] = ()
    companion_dirs: tuple[Path, ...] = ()
    recursive: bool = True
    settle_sec: float = 10.0
    check_open_writers: bool = True
    min_ulog_bytes: int = 4096
    ignore_globs: tuple[str, ...] = ("*.tmp", "*.part", "*.active", "*.lock")


@dataclass(frozen=True)
class PairingConfig:
    enabled: bool = True
    strategy: str = "time_window"
    pad_before_sec: float = 30.0
    pad_after_sec: float = 30.0
    grace_wait_sec: float = 20.0
    max_companion_mb: float = 100.0


@dataclass(frozen=True)
class LogSource:
    kind: str  # "docker" | "service" | "path"
    name: str

    def __str__(self) -> str:
        return self.name if self.kind == "path" else f"{self.kind}:{self.name}"


@dataclass(frozen=True)
class ProgramLogsConfig:
    sources: tuple[LogSource, ...] = ()
    pad_before_sec: float = 60.0
    pad_after_sec: float = 30.0


@dataclass(frozen=True)
class RetryConfig:
    max_attempts: int = 0
    initial_backoff_sec: float = 5.0
    max_backoff_sec: float = 1800.0
    jitter_ratio: float = 0.2


@dataclass(frozen=True)
class NotifyConfig:
    print_report_url: bool = True
    webhook_url_env: str = "FA_WEBHOOK_URL"
    webhook_url: str = ""
    webhook_timeout_sec: float = 10.0


@dataclass(frozen=True)
class Config:
    agent: AgentConfig = field(default_factory=AgentConfig)
    sink: SinkConfig = field(default_factory=SinkConfig)
    watch: WatchConfig = field(default_factory=WatchConfig)
    pairing: PairingConfig = field(default_factory=PairingConfig)
    program_logs: ProgramLogsConfig = field(default_factory=ProgramLogsConfig)
    retry: RetryConfig = field(default_factory=RetryConfig)
    notify: NotifyConfig = field(default_factory=NotifyConfig)


def _expand_path(raw: str, base_dir: Path | None = None) -> Path:
    p = Path(raw).expanduser()
    if not p.is_absolute() and base_dir is not None:
        return (base_dir / p).resolve()
    return p


def _require_section(data: dict[str, Any], name: str) -> dict[str, Any]:
    section = data.get(name, {})
    if not isinstance(section, dict):
        raise ConfigError(f"[{name}] must be a TOML table")
    return section


def _as_float(section: dict[str, Any], key: str, default: float) -> float:
    value = section.get(key, default)
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        raise ConfigError(f"'{key}' must be a number")
    return float(value)


def _as_int(section: dict[str, Any], key: str, default: int) -> int:
    value = section.get(key, default)
    if isinstance(value, bool) or not isinstance(value, int):
        raise ConfigError(f"'{key}' must be an integer")
    return value


def _as_bool(section: dict[str, Any], key: str, default: bool) -> bool:
    value = section.get(key, default)
    if not isinstance(value, bool):
        raise ConfigError(f"'{key}' must be a boolean")
    return value


def _as_str(section: dict[str, Any], key: str, default: str) -> str:
    value = section.get(key, default)
    if not isinstance(value, str):
        raise ConfigError(f"'{key}' must be a string")
    return value


def _as_str_tuple(section: dict[str, Any], key: str, default: tuple[str, ...]) -> tuple[str, ...]:
    value = section.get(key, list(default))
    if not isinstance(value, list) or not all(isinstance(x, str) for x in value):
        raise ConfigError(f"'{key}' must be a list of strings")
    return tuple(value)


def _log_source(raw: str, base_dir: Path) -> LogSource:
    kind, colon, name = raw.strip().partition(":")
    if colon and re.fullmatch(r"[A-Za-z_-]+", kind):
        # The name becomes an argument of a command, so it must not look like an option.
        if kind not in ("docker", "service") or not re.fullmatch(r"[A-Za-z0-9][\w.@:\\-]*", name):
            raise ConfigError(
                f"program_logs.sources: '{raw}' must be docker:<container>, service:<unit>, "
                "or the path of a file or folder"
            )
        return LogSource(kind, name)
    if not raw.strip():
        raise ConfigError("program_logs.sources must not contain an empty entry")
    return LogSource("path", str(_expand_path(raw.strip(), base_dir)))


def load_config(path: Path) -> Config:
    """Load, resolve, and validate a TOML configuration file."""
    cfg_path = path.expanduser().resolve()
    if not cfg_path.is_file():
        raise ConfigError(f"Config file not found: {cfg_path}")
    try:
        with cfg_path.open("rb") as fh:
            raw = tomllib.load(fh)
    except Exception as exc:
        raise ConfigError(f"Failed to parse TOML config {cfg_path}: {exc}") from exc

    base_dir = cfg_path.parent

    agent_raw = _require_section(raw, "agent")
    sink_raw = _require_section(raw, "sink")
    watch_raw = _require_section(raw, "watch")
    pairing_raw = _require_section(raw, "pairing")
    retry_raw = _require_section(raw, "retry")
    notify_raw = _require_section(raw, "notify")
    logs_raw = _require_section(raw, "program_logs")

    agent = AgentConfig(
        vehicle_id=_as_str(agent_raw, "vehicle_id", ""),
        state_db=_expand_path(
            _as_str(agent_raw, "state_db", "~/.local/state/fa-sync/queue.db"), base_dir
        ),
        scan_interval_sec=_as_float(agent_raw, "scan_interval_sec", 5.0),
        log_format=_as_str(agent_raw, "log_format", "text").lower(),
        log_level=_as_str(agent_raw, "log_level", "info").lower(),
    )

    api_key_env = _as_str(sink_raw, "api_key_env", "FA_API_KEY")
    api_key_literal = _as_str(sink_raw, "api_key", "")
    resolved_api_key = os.environ.get(api_key_env, "") or api_key_literal

    sink = SinkConfig(
        mode=_as_str(sink_raw, "mode", "api").lower(),
        base_url=_as_str(sink_raw, "base_url", DEFAULT_BASE_URL).rstrip("/"),
        app_url=_as_str(sink_raw, "app_url", "").rstrip("/"),
        api_key_env=api_key_env,
        api_key=resolved_api_key,
        presign_threshold_mb=_as_float(sink_raw, "presign_threshold_mb", 95.0),
        timeout_sec=_as_float(sink_raw, "timeout_sec", 60.0),
        wait_for_ready=_as_bool(sink_raw, "wait_for_ready", True),
        poll_interval_sec=_as_float(sink_raw, "poll_interval_sec", 5.0),
        poll_timeout_sec=_as_float(sink_raw, "poll_timeout_sec", 300.0),
        dry_run_dir=_expand_path(_as_str(sink_raw, "dry_run_dir", "./dry-run-out"), base_dir),
    )

    px4_dirs = tuple(_expand_path(p, base_dir) for p in _as_str_tuple(watch_raw, "px4_dirs", ()))
    companion_dirs = tuple(
        _expand_path(p, base_dir) for p in _as_str_tuple(watch_raw, "companion_dirs", ())
    )
    watch = WatchConfig(
        px4_dirs=px4_dirs,
        companion_dirs=companion_dirs,
        recursive=_as_bool(watch_raw, "recursive", True),
        settle_sec=_as_float(watch_raw, "settle_sec", 10.0),
        check_open_writers=_as_bool(watch_raw, "check_open_writers", True),
        min_ulog_bytes=_as_int(watch_raw, "min_ulog_bytes", 4096),
        ignore_globs=_as_str_tuple(
            watch_raw, "ignore_globs", ("*.tmp", "*.part", "*.active", "*.lock")
        ),
    )

    pairing = PairingConfig(
        enabled=_as_bool(pairing_raw, "enabled", True),
        strategy=_as_str(pairing_raw, "strategy", "time_window"),
        pad_before_sec=_as_float(pairing_raw, "pad_before_sec", 30.0),
        pad_after_sec=_as_float(pairing_raw, "pad_after_sec", 30.0),
        grace_wait_sec=_as_float(pairing_raw, "grace_wait_sec", 20.0),
        max_companion_mb=_as_float(pairing_raw, "max_companion_mb", 100.0),
    )

    program_logs = ProgramLogsConfig(
        sources=tuple(
            dict.fromkeys(_log_source(s, base_dir) for s in _as_str_tuple(logs_raw, "sources", ()))
        ),
        pad_before_sec=_as_float(logs_raw, "pad_before_sec", 60.0),
        pad_after_sec=_as_float(logs_raw, "pad_after_sec", 30.0),
    )

    retry = RetryConfig(
        max_attempts=_as_int(retry_raw, "max_attempts", 0),
        initial_backoff_sec=_as_float(retry_raw, "initial_backoff_sec", 5.0),
        max_backoff_sec=_as_float(retry_raw, "max_backoff_sec", 1800.0),
        jitter_ratio=_as_float(retry_raw, "jitter_ratio", 0.2),
    )

    webhook_url_env = _as_str(notify_raw, "webhook_url_env", "FA_WEBHOOK_URL")
    webhook_url_literal = _as_str(notify_raw, "webhook_url", "")
    resolved_webhook_url = os.environ.get(webhook_url_env, "") or webhook_url_literal

    notify = NotifyConfig(
        print_report_url=_as_bool(notify_raw, "print_report_url", True),
        webhook_url_env=webhook_url_env,
        webhook_url=resolved_webhook_url,
        webhook_timeout_sec=_as_float(notify_raw, "webhook_timeout_sec", 10.0),
    )

    cfg = Config(
        agent=agent,
        sink=sink,
        watch=watch,
        pairing=pairing,
        program_logs=program_logs,
        retry=retry,
        notify=notify,
    )
    validate_config(cfg)
    return cfg


def validate_config(cfg: Config) -> None:
    """Validate configuration invariants."""
    if cfg.agent.scan_interval_sec <= 0:
        raise ConfigError("agent.scan_interval_sec must be > 0")
    if cfg.agent.log_format not in ("text", "json"):
        raise ConfigError("agent.log_format must be 'text' or 'json'")
    if cfg.agent.log_level not in ("debug", "info", "warning", "error"):
        raise ConfigError("agent.log_level must be debug, info, warning, or error")

    if cfg.sink.mode not in ("api", "dry_run"):
        raise ConfigError("sink.mode must be 'api' or 'dry_run'")
    if cfg.sink.mode == "api" and not cfg.sink.base_url.startswith(("http://", "https://")):
        raise ConfigError("sink.base_url must start with http:// or https://")
    if cfg.sink.presign_threshold_mb <= 0:
        raise ConfigError("sink.presign_threshold_mb must be > 0")
    if cfg.sink.timeout_sec <= 0:
        raise ConfigError("sink.timeout_sec must be > 0")
    if cfg.sink.poll_interval_sec <= 0:
        raise ConfigError("sink.poll_interval_sec must be > 0")
    if cfg.sink.poll_timeout_sec <= 0:
        raise ConfigError("sink.poll_timeout_sec must be > 0")

    if not cfg.watch.px4_dirs:
        raise ConfigError("watch.px4_dirs must contain at least one directory")
    if cfg.watch.settle_sec < 0:
        raise ConfigError("watch.settle_sec must be >= 0")
    if cfg.watch.min_ulog_bytes < 7:
        raise ConfigError("watch.min_ulog_bytes must be >= 7")

    if cfg.pairing.strategy != "time_window":
        raise ConfigError("pairing.strategy must be 'time_window'")
    if cfg.pairing.pad_before_sec < 0 or cfg.pairing.pad_after_sec < 0:
        raise ConfigError("pairing pad windows must be >= 0")
    if cfg.pairing.grace_wait_sec < 0:
        raise ConfigError("pairing.grace_wait_sec must be >= 0")
    if cfg.pairing.max_companion_mb <= 0:
        raise ConfigError("pairing.max_companion_mb must be > 0")

    if not all(
        0 <= pad <= 3600
        for pad in (cfg.program_logs.pad_before_sec, cfg.program_logs.pad_after_sec)
    ):
        raise ConfigError("program_logs pad windows must be between 0 and 3600")
    if cfg.retry.max_attempts < 0:
        raise ConfigError("retry.max_attempts must be >= 0")
    if cfg.retry.initial_backoff_sec <= 0:
        raise ConfigError("retry.initial_backoff_sec must be > 0")
    if cfg.retry.max_backoff_sec < cfg.retry.initial_backoff_sec:
        raise ConfigError("retry.max_backoff_sec must be >= retry.initial_backoff_sec")
    if not (0.0 <= cfg.retry.jitter_ratio <= 1.0):
        raise ConfigError("retry.jitter_ratio must be between 0.0 and 1.0")
    if cfg.notify.webhook_timeout_sec <= 0:
        raise ConfigError("notify.webhook_timeout_sec must be > 0")
