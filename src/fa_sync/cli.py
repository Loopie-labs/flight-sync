"""Command-line interface for flight-sync (fa-sync)."""

from __future__ import annotations

import argparse
import json
import sys
import tempfile
import time
from pathlib import Path

from . import __version__
from .config import Config, ConfigError, load_config
from .daemon import SyncEngine
from .logging_setup import configure_logging
from .pairing import pair_artifacts
from .program_logs import collect
from .queue import UploadQueue
from .watcher import DirectoryWatcher, FileCandidate


def _build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="fa-sync",
        description=(
            "Lightweight companion-computer uploader for PX4 ULog and ROS 2 MCAP/JSONL logs."
        ),
    )
    parser.add_argument("--version", action="version", version=f"fa-sync {__version__}")

    sub = parser.add_subparsers(dest="command", required=True)

    for name, help_text in (
        ("run", "Run the uploader daemon loop"),
        ("once", "Perform one scan, pair, enqueue, and upload pass"),
        ("retry", "Requeue failed jobs for immediate retry"),
        ("inspect", "Inspect detected files and prospective pairs without uploading"),
        ("validate-config", "Validate a TOML configuration file"),
    ):
        cmd = sub.add_parser(name, help=help_text)
        cmd.add_argument("--config", required=True, type=Path, help="Path to config.toml")

    status_cmd = sub.add_parser("status", help="Show queue counts and recent uploads")
    status_cmd.add_argument("--config", required=True, type=Path, help="Path to config.toml")
    status_cmd.add_argument("--json", action="store_true", help="Emit JSON output")
    status_cmd.add_argument("--limit", type=int, default=20, help="Recent jobs to show")

    return parser


def _cmd_status(args: argparse.Namespace) -> int:
    cfg = load_config(args.config)
    with UploadQueue(cfg.agent.state_db) as queue:
        counts = queue.stats()
        recent = queue.list_recent(limit=args.limit)

    if args.json:
        payload = {
            "stats": counts,
            "recent": [
                {
                    "id": j.id,
                    "status": j.status,
                    "pairing_status": j.pairing_status,
                    "companion_status": j.companion_status,
                    "program_logs_status": j.logs_status,
                    "ulog": Path(j.ulog_path).name,
                    "companion": Path(j.companion_path).name if j.companion_path else None,
                    "flight_id": j.flight_id,
                    "report_url": j.report_url,
                    "attempts": j.attempts,
                    "last_error": j.last_error,
                }
                for j in recent
            ],
        }
        print(json.dumps(payload, indent=2))
        return 0

    print(
        f"Queue: total={counts['total']} queued={counts['queued']} "
        f"uploading={sum(n for s, n in counts.items() if s.startswith('uploading'))} "
        f"processing={counts['processing']} done={counts['done']} failed={counts['failed']}"
    )
    for j in recent:
        comp = f" + {Path(j.companion_path).name}" if j.companion_path else ""
        if j.logs_status != "none":
            comp += f" + program logs {j.logs_status}"
        err = f" err={j.last_error}" if j.last_error else ""
        fid = f" flight={j.flight_id}" if j.flight_id else ""
        print(
            f"  #{j.id} [{j.status}] {Path(j.ulog_path).name}{comp} ({j.pairing_status}){fid}{err}"
        )
    return 0


def _newest_flight(cfg: Config, ulogs: list[FileCandidate]) -> dict[str, object] | None:
    """What would be sent with the newest log, without keeping or sending it."""
    if not ulogs or not cfg.program_logs.sources:
        return None
    ulog = max(ulogs, key=lambda u: u.end_ts)
    shown: dict[str, object] = {"ulog": ulog.path.name}
    if not ulog.window_known:
        return {**shown, "problems": ["the log does not show when the flight was"]}
    with tempfile.TemporaryDirectory() as folder:
        found = collect(
            cfg.program_logs.sources,
            ulog.start_ts - cfg.program_logs.pad_before_sec,
            ulog.end_ts + cfg.program_logs.pad_after_sec,
            Path(folder) / "logs",
        )
    logs = [
        {
            "source": item.source,
            "file": item.path.name,
            "lines": item.lines,
            "bytes": item.size,
            "secrets_removed": item.secrets_removed,
            "only_the_end": item.cut,
        }
        for item in found.logs
    ]
    return {**shown, "program_logs": logs, "problems": found.problems}


def _cmd_inspect(args: argparse.Namespace) -> int:
    cfg = load_config(args.config)
    watcher = DirectoryWatcher(cfg.watch)
    ulogs, companions, pending = watcher.scan()
    if any(reason.startswith("settling") for reason in pending.values()):
        # Only a second look shows whether a file is still being written.
        time.sleep(cfg.watch.settle_sec)
        ulogs, companions, pending = watcher.scan()
    pairs, deferred = pair_artifacts(
        ulogs, companions, cfg.pairing, bool(cfg.watch.companion_dirs), time.monotonic()
    )

    output = {
        "mode": "ulog_only"
        if not cfg.watch.companion_dirs or not cfg.pairing.enabled
        else "paired",
        "px4_dirs": [str(p) for p in cfg.watch.px4_dirs],
        "companion_dirs": [str(p) for p in cfg.watch.companion_dirs],
        "settled_ulogs": [str(u.path) for u in ulogs],
        "settled_companions": [str(c.path) for c in companions],
        "pending": pending,
        "pairs": [
            {
                "ulog": p.ulog.path.name,
                "companion": p.companion.path.name if p.companion else None,
                "status": p.status,
                "overlap_sec": p.overlap_sec,
            }
            for p in pairs
        ],
        "deferred_ulogs": [str(u.path) for u in deferred],
    }
    newest = _newest_flight(cfg, ulogs)
    if newest is not None:
        output["newest_flight"] = newest
    print(json.dumps(output, indent=2))
    return 0


def main(argv: list[str] | None = None) -> int:
    parser = _build_parser()
    args = parser.parse_args(argv)

    try:
        if args.command == "validate-config":
            cfg = load_config(args.config)
            mode = (
                "ulog_only" if not cfg.watch.companion_dirs or not cfg.pairing.enabled else "paired"
            )
            print(
                f"OK: valid config (sink={cfg.sink.mode}, "
                f"mode={mode}, base_url={cfg.sink.base_url})"
            )
            if cfg.program_logs.sources:
                print("Program logs: " + ", ".join(str(s) for s in cfg.program_logs.sources))
            if cfg.sink.mode == "api" and not cfg.sink.api_key:
                print(f"Warning: no API key. Set {cfg.sink.api_key_env}.", file=sys.stderr)
            return 0

        if args.command == "status":
            return _cmd_status(args)

        if args.command == "inspect":
            return _cmd_inspect(args)

        cfg = load_config(args.config)
        configure_logging(cfg.agent.log_format, cfg.agent.log_level)

        if args.command == "retry":
            with UploadQueue(cfg.agent.state_db) as queue:
                count = queue.requeue_failed()
            print(f"Requeued {count} failed job(s).")
            return 0

        engine = SyncEngine(cfg)
        try:
            if args.command == "once":
                summary = engine.run_until_settled()
                print(json.dumps(summary))
                return 0
            if args.command == "run":
                engine.run_forever()
                return 0
        finally:
            engine.close()

    except ConfigError as exc:
        print(f"Config error: {exc}", file=sys.stderr)
        return 2
    except KeyboardInterrupt:
        return 130

    return 1


if __name__ == "__main__":
    raise SystemExit(main())
