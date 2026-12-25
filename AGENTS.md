# Guide for people and coding agents

**This repo is public.** `fa-sync` runs on a drone's companion computer, finds finished PX4 logs and uploads them when there is a
network. Analysis does not belong here. What is in scope: [CONTRIBUTING.md](CONTRIBUTING.md).

| File in `src/fa_sync/` | What it does |
|---|---|
| `daemon.py` | The main loop: find, pair, queue, upload |
| `watcher.py` | Finds logs that are finished |
| `pairing.py`, `linetime.py` | Match companion logs and program logs with a flight by time |
| `program_logs.py`, `redact.py` | Collect the text logs of the user's own programs, and take secrets out before upload |
| `queue.py` | The queue on disk (SQLite) |
| `client.py`, `webhook.py` | Upload to the API, tell the user's webhook |
| `config.py`, `cli.py` | Settings and commands |

## Rules

- **Power can go at any moment.** A flight in the queue must survive that and must not be uploaded twice.
- **Several processes open the queue at once**, for example the service and `fa-sync status`. Changes to the tables go into
  `_prepare_tables`, and queues of older versions must still open.
- **The network fails often.** Try again later with growing pauses. Give up only on an answer that cannot change.
- Never change or delete the user's logs.
- Text logs can hold secrets. They go through `redact.py` before they leave the vehicle.
- Python 3.10, standard library only, plus `tomli` on 3.10.

## Test

```bash
python3 -m venv .venv && .venv/bin/pip install -e ".[dev]"
.venv/bin/ruff check src tests && .venv/bin/pytest -q
```

Merging releases nothing. No vehicle logs, keys or private addresses in the repo.
