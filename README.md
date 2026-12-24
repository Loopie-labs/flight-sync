# flight-sync

[![CI](https://github.com/Loopie-labs/flight-sync/actions/workflows/ci.yml/badge.svg)](https://github.com/Loopie-labs/flight-sync/actions/workflows/ci.yml)
[![License: Apache-2.0](https://img.shields.io/badge/License-Apache_2.0-blue.svg)](LICENSE)

Lightweight, offline-first companion-computer log uploader (`fa-sync`) for PX4 `.ulg` flight logs and optional ROS 2 `.mcap` / `.jsonl` companion telemetry.

Runs on Jetson, VOXL, Raspberry Pi, and standard Linux hosts with **zero third-party runtime dependencies on Python 3.11+** (only `tomli` on Python 3.10).

## Features

- **ULog-only by default, companion opt-in:** Watch PX4 `.ulg` directories out of the box; optionally add ROS 2 `.mcap` or `.jsonl` directories to pair companion logs from the same flight window.
- **Your programs' logs, opt-in:** Sends what your Docker containers, systemd services and text log files wrote during the flight, after removing likely secrets on the vehicle. No change to your code.
- **Safe completion detection:** Ignores temp/active files, enforces size + mtime stability (`settle_sec`), checks for open writers (`/proc/*/fd` on Linux, `lsof` fallback on macOS), and validates file headers/footers (`.ulg` magic, `.mcap` header **and** footer magic, `.jsonl` trailing JSON line).
- **1-to-1 time-window pairing:** Pairs back-to-back flights by overlap duration (tie-break: closest midpoint) on a single-host clock and attaches a lightweight JSON manifest. Never blocks `.ulg` uploads if no companion log arrives within `grace_wait_sec`.
- **Offline-first SQLite queue & idempotent retries:** Persists upload state (`queued` → `uploading_ulog` → `processing` → `uploading_logs` → `uploading_companion` → `done` | `failed`) in WAL mode with local SHA-256 deduplication, server-side `X-Content-SHA256` idempotency, and capped exponential backoff with jitter.
- **FlightAssistant `/v1/` API & custom/dry-run sinks:** Supports `https://api.flightassistant.app` with `fi_` API keys, self-hosted/mock endpoints, or local `dry_run` output bundles. Streams files in 1 MB chunks and uses presigned `PUT` for large `.ulg` files.
- **Structured logs & optional webhook:** Text or JSON logs, optional report URL printing, and non-fatal webhook POST on completion.

## Installation

Install with `pipx` (recommended on companion computers):

```bash
pipx install git+https://github.com/Loopie-labs/flight-sync.git@v0.2.0
```

Or install into a virtual environment:

```bash
git clone https://github.com/Loopie-labs/flight-sync.git
cd flight-sync
python3 -m venv .venv
source .venv/bin/activate
pip install .
```

## Quickstart

### 1. ULog-only (default)

Copy the sample config and set your PX4 log directory:

```bash
cp config/config.example.toml config.toml
export FA_API_KEY="fi_your_key_here"

fa-sync validate-config --config config.toml
fa-sync inspect --config config.toml
fa-sync once --config config.toml
```

The first run uploads every `.ulg` file already in `px4_dirs`, and each one counts towards your plan's monthly limit. Point it at an empty or trimmed folder if you only want new flights.

Run continuously:

```bash
fa-sync run --config config.toml
```

### 2. ULog + ROS 2 MCAP / JSONL

Enable `companion_dirs` in `config.toml`:

```toml
[watch]
px4_dirs = ["/var/lib/px4/log"]
companion_dirs = ["/var/lib/ros2/bags"]

[pairing]
enabled = true
pad_before_sec = 30.0
pad_after_sec = 30.0
grace_wait_sec = 20.0
```

When `companion_dirs` is empty (or `pairing.enabled = false`), `grace_wait_sec` is skipped and `.ulg` files enqueue immediately after settling.

### 3. Your programs' text logs

List where your programs log, once:

```toml
[program_logs]
sources = ["docker:autonomy", "service:planner", "~/.ros/log"]
```

| Source | What it reads | Right it needs |
| --- | --- | --- |
| `docker:<container>` | `docker logs`, both outputs | Use of Docker |
| `service:<unit>` | `journalctl --unit`, system services | Group `systemd-journal` |
| A file or folder | `.log`, `.txt`, `.out`, `.err` and numbered ones such as `.log.1`, also in subfolders | Read access |

- **Only the flight:** from 60 s before the flight to 30 s after it (`pad_before_sec`, `pad_after_sec`). The upload waits for those 30 s.
- **Times:** each file needs lines that start with a date and time or seconds since 1970, as ROS, Docker and most loggers write. A line without a time stays with the line before it. A file without any is left out.
- **Secrets:** passwords, tokens, keys and logins in web addresses are replaced with `[removed]` on the vehicle. This finds the common forms, **not every secret**. Logs can also hold positions and names. Look before you send: `fa-sync inspect` shows how much each source gives for the newest flight, and `mode = "dry_run"` writes the exact files.
- **Limits:** 20 files, about 19 MB each and 57 MB together per flight. Of a longer log, the end is kept.
- **Collected at once:** the logs are copied to `<state_db>-program-logs`, readable only by the service's user, until they are sent. They survive an outage and a container that is removed.
- **Problems:** a source that is missing or not readable is named in the log and skipped, and so is one that takes more than 60 s. With less than 500 MB free on the disk, no logs are collected. The flight is uploaded anyway, also when the server is too old to take program logs.

The flight's time is that of the `.ulg` file's last write. If the log was copied here later, its GPS time is used. A copied log without GPS time gets the wrong time, so copy it with its date (`cp -p`, `scp -p`, `rsync -t`).

### 4. Dry-run / Self-hosted

```toml
[sink]
mode = "dry_run"
dry_run_dir = "./dry-run-out"
```

Each flight produces `<dry_run_dir>/<ulog_sha256[:12]>/` containing `manifest.json`, `payload_summary.json`, and copies of the artifacts, with program logs in `program_logs/`.

## CLI Reference

| Command | Description |
| --- | --- |
| `fa-sync run --config <path>` | Run the uploader daemon (handles `SIGINT`/`SIGTERM` cleanly). |
| `fa-sync once --config <path>` | Upload what is there now, then exit. Waits `settle_sec` (and `grace_wait_sec` for a companion log) first. |
| `fa-sync status --config <path> [--json]` | Show queue counts and recent uploads. |
| `fa-sync retry --config <path>` | Requeue failed jobs for immediate retry. |
| `fa-sync inspect --config <path>` | Show detected files, stability state, prospective pairs, and the newest flight's program logs without uploading. Waits `settle_sec` first. |
| `fa-sync validate-config --config <path>` | Parse and validate the TOML configuration. |

## FlightAssistant `/v1/` API Contract

1. **Create / upload `.ulg`:** `POST /v1/flights` with `Authorization: Bearer <fi_...>`, `X-Content-SHA256: <sha256>`, and optional `manifest` JSON.
   - Files `< presign_threshold_mb` (default `95` MB): `multipart/form-data` with `file`, `sha256`, and optional `manifest`.
   - Files `>= presign_threshold_mb`: JSON `{"filename", "size", "sha256", "manifest"}` → streaming `PUT` to `upload.url` → `POST /v1/flights/{id}/process`.
   - Repeated retries with the same `X-Content-SHA256` return `200 OK` idempotently with the existing flight record.
2. **Wait for ready:** Poll `GET /v1/flights/{id}` until `status == "ready"` (when there is a companion file or program log, or `wait_for_ready = true`).
3. **Attach program logs (if any):** `POST /v1/flights/{id}/companion` as `multipart/form-data` with one `logs` part per text file.
4. **Attach companion (if paired):** `POST /v1/flights/{id}/companion` as `multipart/form-data` with `manifest` JSON and `files` (`.mcap` ≤ 100 MB or `.jsonl`/`.ndjson` ≤ 50 MB). Oversized companions are skipped with status `skipped_too_large` without failing the flight.

## systemd Service

```bash
sudo mkdir -p /etc/flight-sync
sudo cp config/config.example.toml /etc/flight-sync/config.toml
# The service can only write to /var/lib/flight-sync, so the queue has to be there
sudo sed -i 's#^state_db = .*#state_db = "/var/lib/flight-sync/queue.db"#' /etc/flight-sync/config.toml
sudo cp config/fa-sync.service.template /etc/systemd/system/fa-sync.service
# Edit User=, ExecStart= (see `which fa-sync`), and /etc/flight-sync/env (FA_API_KEY=fi_...)
# For [program_logs], also SupplementaryGroups=. The service has its own /tmp, so it cannot read logs there.
sudo systemctl daemon-reload
sudo systemctl enable --now fa-sync
sudo journalctl -u fa-sync -f
```

## SITL End-to-End Validation

If you have headless Gazebo, PX4 SITL, and ROS 2 (`rosbag2_storage_mcap`) installed, you can run the 7-scenario validation suite (clean offboard mission, rapid back-to-back sorties, unpaired `.ulg`, mid-flight `SIGKILL`, outage + daemon restart dedup, mid-transfer TCP drop, and `RTF < 1`):

```bash
./scripts/validate_sitl.sh
```

## License

Apache-2.0 — see [LICENSE](LICENSE).
