# Contributing to `flight-sync`

Thanks for helping keep `flight-sync` small, boring, and reliable.

## Scope

This repository intentionally handles **only**:
1. Detecting completed PX4 `.ulg` logs and optional companion `.mcap` / `.jsonl` logs.
2. Pairing companion logs with `.ulg` files by flight time window.
3. Collecting the text logs of the user's own programs for the time of a flight, when configured.
4. Queueing uploads safely offline with deduplication and exponential backoff.
5. Uploading artifacts and emitting concise logs / optional report-URL webhooks.

Flight diagnostics, anomaly detection, and fleet baselines belong on the server side, not in this daemon.

## Development Setup

```bash
python3 -m venv .venv
source .venv/bin/activate
pip install -e ".[dev]"
```

Run checks before opening a pull request:

```bash
ruff check src tests
pytest -v
```

## Guidelines

- Keep runtime dependencies minimal (Python standard library first; only `tomli` on Python 3.10).
- Never commit API keys, private endpoints, or vehicle logs.
- Prefer small, testable modules and preserve crash-safe queue semantics.
