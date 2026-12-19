# flight-sync

Lightweight, offline-first companion-computer log uploader (`fa-sync`) for PX4 `.ulg` flight logs and optional ROS 2 `.mcap` / `.jsonl` companion telemetry.

Runs cleanly on Jetson, VOXL, Raspberry Pi, and standard Linux hosts with **zero third-party runtime dependencies on Python 3.11+** (only `tomli` on Python 3.10).

## Features

- **ULog-only by default, companion opt-in:** Watch PX4 `.ulg` directories out of the box; optionally add ROS 2 `.mcap` or `.jsonl` directories to pair companion logs from the same flight window.
- **Safe completion detection:** Ignores temp/active files, enforces size + mtime stability (`settle_sec`), checks for open writers (`/proc/*/fd` on Linux, `lsof` fallback on macOS), and validates file headers/footers (`.ulg` magic, `.mcap` header **and** footer magic, `.jsonl` trailing JSON line).
- **1-to-1 time-window pairing:** Pairs back-to-back flights by overlap duration (tie-break: closest midpoint) on a single-host clock and attaches a lightweight JSON manifest. Never blocks `.ulg` uploads if no companion log arrives within `grace_wait_sec`.
- **Offline-first SQLite queue:** Persists upload state (`queued` → `uploading_ulog` → `processing` → `uploading_companion` → `done` | `failed`) in WAL mode with SHA-256 deduplication and capped exponential backoff with jitter. Crash/restart mid-upload never duplicates flights.
- **FlightAssistant `/v1/` API & custom/dry-run sinks:** Supports `https://flightassistant.app` with `fi_` API keys, self-hosted/mock endpoints, or local `dry_run` output bundles. Streams files in 1 MB chunks and uses presigned PUT for large `.ulg` files.
- **Structured logs & optional webhook:** Text or JSON logs, optional report URL printing, and non-fatal webhook POST on completion.

## Installation

```bash
python3 -m venv .venv
source .venv/bin/activate
pip install -e .
```

Or with `pipx`:

```bash
pipx install .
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

### 3. Dry-run / Self-hosted

```toml
[sink]
mode = "dry_run"
dry_run_dir = "./dry-run-out"
```

Each flight produces `<dry_run_dir>/<ulog_sha256[:12]>/` containing `manifest.json`, `payload_summary.json`, and copies of the artifacts.

## CLI Reference

| Command | Description |
| --- | --- |
| `fa-sync run --config <path>` | Run the uploader daemon (handles `SIGINT`/`SIGTERM` cleanly). |
| `fa-sync once --config <path>` | Perform one scan, pair, enqueue, and queue-flush pass. |
| `fa-sync status --config <path> [--json]` | Show queue counts and recent uploads. |
| `fa-sync retry --config <path>` | Move failed jobs back to `queued` for immediate retry. |
| `fa-sync inspect --config <path>` | Show detected files, stability state, and prospective pairs without uploading. |
| `fa-sync validate-config --config <path>` | Parse and validate the TOML configuration. |

## FlightAssistant `/v1/` API Contract

1. **Create / upload `.ulg`:** `POST /v1/flights` with `Authorization: Bearer <fi_...>`
   - Files `< presign_threshold_mb` (default `95` MB): `multipart/form-data` with field `file`.
   - Files `>= presign_threshold_mb`: JSON `{"filename", "size"}` → streaming `PUT` to `upload.url` → `POST /v1/flights/{id}/process`.
2. **Wait for ready:** Poll `GET /v1/flights/{id}` until `status == "ready"` (when companion upload or `wait_for_ready = true`).
3. **Attach companion (if paired):** `POST /v1/flights/{id}/companion` as `multipart/form-data` with `manifest` JSON and `files` (`.mcap` ≤ 100 MB or `.jsonl`/`.ndjson` ≤ 50 MB). Oversized companions are skipped with status `skipped_too_large` without failing the flight.

## systemd Service

```bash
sudo mkdir -p /etc/flight-sync /var/lib/flight-sync
sudo cp config/config.example.toml /etc/flight-sync/config.toml
sudo cp config/fa-sync.service.template /etc/systemd/system/fa-sync.service
# Edit User=, ExecStart=, and /etc/flight-sync/env (FA_API_KEY=fi_...)
sudo systemctl daemon-reload
sudo systemctl enable --now fa-sync
sudo journalctl -u fa-sync -f
```

## License

MIT — see [LICENSE](LICENSE).
