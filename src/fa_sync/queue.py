"""Offline-first SQLite WAL queue with SHA-256 deduplication and backoff."""

from __future__ import annotations

import json
import random
import sqlite3
import time
from dataclasses import dataclass
from pathlib import Path
from typing import Any

VALID_STATUSES = (
    "queued",
    "uploading_ulog",
    "processing",
    "uploading_companion",
    "uploading_logs",
    "done",
    "failed",
)

_SCHEMA = """
CREATE TABLE IF NOT EXISTS uploads (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    ulog_sha256 TEXT UNIQUE NOT NULL,
    ulog_path TEXT NOT NULL,
    companion_path TEXT,
    companion_sha256 TEXT,
    pairing_status TEXT NOT NULL,
    manifest_json TEXT NOT NULL,
    status TEXT NOT NULL,
    flight_id TEXT,
    report_url TEXT,
    companion_status TEXT NOT NULL DEFAULT 'none',
    attempts INTEGER NOT NULL DEFAULT 0,
    next_attempt_at REAL NOT NULL,
    last_error TEXT,
    created_at REAL NOT NULL,
    updated_at REAL NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_uploads_status_next ON uploads (status, next_attempt_at);
CREATE INDEX IF NOT EXISTS idx_uploads_companion_sha ON uploads (companion_sha256);
"""
# Added after the first release; an existing queue gets them when it is opened.
_LATER_COLUMNS = {"logs_status": "TEXT NOT NULL DEFAULT 'none'"}


@dataclass(frozen=True)
class UploadJob:
    id: int
    ulog_sha256: str
    ulog_path: str
    companion_path: str | None
    companion_sha256: str | None
    pairing_status: str
    manifest_json: str
    status: str
    flight_id: str | None
    report_url: str | None
    companion_status: str
    attempts: int
    next_attempt_at: float
    last_error: str | None
    created_at: float
    updated_at: float
    logs_status: str = "none"

    @property
    def manifest(self) -> dict[str, Any]:
        return json.loads(self.manifest_json)


def compute_backoff(
    attempts: int,
    initial_sec: float,
    max_sec: float,
    jitter_ratio: float,
    rng: random.Random | None = None,
) -> float:
    """Calculate capped exponential backoff with symmetric multiplicative jitter."""
    exp = max(0, attempts - 1)
    base = min(max_sec, initial_sec * (2**exp))
    if jitter_ratio <= 0:
        return base
    rand = (
        rng.uniform(1.0 - jitter_ratio, 1.0 + jitter_ratio)
        if rng
        else random.uniform(1.0 - jitter_ratio, 1.0 + jitter_ratio)
    )
    return max(0.1, min(max_sec, base * rand))


class UploadQueue:
    """Persistent SQLite WAL upload queue."""

    def __init__(self, db_path: Path) -> None:
        self.db_path = db_path
        self.db_path.parent.mkdir(parents=True, exist_ok=True)
        self._conn = sqlite3.connect(str(self.db_path), timeout=30.0)
        self._conn.row_factory = sqlite3.Row
        self._conn.execute("PRAGMA busy_timeout=15000;")
        try:
            self._use_wal()
            self._prepare_tables()
        except BaseException:
            self._conn.close()
            raise

    def _use_wal(self) -> None:
        """Turn WAL on. SQLite does not wait for others here, whatever the busy timeout says."""
        deadline = time.monotonic() + 15.0
        while True:
            try:
                self._conn.execute("PRAGMA journal_mode=WAL;")
                return
            except sqlite3.OperationalError as exc:
                if "locked" not in str(exc) or time.monotonic() >= deadline:
                    raise
                time.sleep(0.05)

    def _prepare_tables(self) -> None:
        """Create or extend the tables, one process at a time.

        The service and a command such as `fa-sync status` may both open a new queue.
        """
        if {"id", *_LATER_COLUMNS} <= self._columns():
            return  # up to date: do not wait for a service that is writing
        self._conn.execute("BEGIN IMMEDIATE")
        try:
            for statement in _SCHEMA.split(";"):
                if statement.strip():
                    self._conn.execute(statement)
            present = self._columns()
            for name, kind in _LATER_COLUMNS.items():
                if name not in present:
                    self._conn.execute(f"ALTER TABLE uploads ADD COLUMN {name} {kind}")
        except BaseException:
            self._conn.rollback()
            raise
        self._conn.commit()

    def _columns(self) -> set[str]:
        return {row["name"] for row in self._conn.execute("PRAGMA table_info(uploads)")}

    def close(self) -> None:
        self._conn.close()

    def __enter__(self) -> UploadQueue:
        return self

    def __exit__(self, *_: object) -> None:
        self.close()

    def _row_to_job(self, row: sqlite3.Row) -> UploadJob:
        return UploadJob(
            id=int(row["id"]),
            ulog_sha256=str(row["ulog_sha256"]),
            ulog_path=str(row["ulog_path"]),
            companion_path=row["companion_path"],
            companion_sha256=row["companion_sha256"],
            pairing_status=str(row["pairing_status"]),
            manifest_json=str(row["manifest_json"]),
            status=str(row["status"]),
            flight_id=row["flight_id"],
            report_url=row["report_url"],
            companion_status=str(row["companion_status"]),
            attempts=int(row["attempts"]),
            next_attempt_at=float(row["next_attempt_at"]),
            last_error=row["last_error"],
            created_at=float(row["created_at"]),
            updated_at=float(row["updated_at"]),
            logs_status=str(row["logs_status"]),
        )

    def has_ulog_sha(self, ulog_sha256: str) -> bool:
        row = self._conn.execute(
            "SELECT 1 FROM uploads WHERE ulog_sha256 = ? LIMIT 1", (ulog_sha256,)
        ).fetchone()
        return row is not None

    def known_paths(self) -> set[str]:
        rows = self._conn.execute("SELECT ulog_path, companion_path FROM uploads").fetchall()
        out: set[str] = set()
        for r in rows:
            if r["ulog_path"]:
                out.add(str(r["ulog_path"]))
            if r["companion_path"]:
                out.add(str(r["companion_path"]))
        return out

    def known_companion_shas(self) -> set[str]:
        rows = self._conn.execute(
            "SELECT companion_sha256 FROM uploads WHERE companion_sha256 IS NOT NULL"
        ).fetchall()
        return {str(r["companion_sha256"]) for r in rows}

    def enqueue(
        self,
        *,
        ulog_sha256: str,
        ulog_path: str,
        companion_path: str | None,
        companion_sha256: str | None,
        pairing_status: str,
        manifest: dict[str, Any],
        has_logs: bool = False,
        now: float | None = None,
    ) -> bool:
        """Insert a new upload job. Returns False if ulog_sha256 already exists."""
        ts = time.time() if now is None else now
        companion_status = "pending" if companion_path else "none"
        try:
            self._conn.execute(
                """
                INSERT INTO uploads (
                    ulog_sha256, ulog_path, companion_path, companion_sha256,
                    pairing_status, manifest_json, status, companion_status,
                    logs_status, attempts, next_attempt_at, created_at, updated_at
                ) VALUES (?, ?, ?, ?, ?, ?, 'queued', ?, ?, 0, ?, ?, ?)
                """,
                (
                    ulog_sha256,
                    ulog_path,
                    companion_path,
                    companion_sha256,
                    pairing_status,
                    json.dumps(manifest, separators=(",", ":")),
                    companion_status,
                    "pending" if has_logs else "none",
                    ts,
                    ts,
                    ts,
                ),
            )
            self._conn.commit()
            return True
        except sqlite3.IntegrityError:
            return False

    def claim_due(self, now: float | None = None, limit: int = 20) -> list[UploadJob]:
        ts = time.time() if now is None else now
        rows = self._conn.execute(
            """
            SELECT * FROM uploads
            WHERE status NOT IN ('done', 'failed')
              AND next_attempt_at <= ?
            ORDER BY id ASC
            LIMIT ?
            """,
            (ts, limit),
        ).fetchall()
        return [self._row_to_job(r) for r in rows]

    def mark_state(
        self,
        job_id: int,
        status: str,
        *,
        flight_id: str | None = None,
        report_url: str | None = None,
        companion_status: str | None = None,
        logs_status: str | None = None,
        last_error: str | None = None,
        now: float | None = None,
    ) -> None:
        if status not in VALID_STATUSES:
            raise ValueError(f"Invalid status: {status}")
        ts = time.time() if now is None else now
        sets = ["status = ?", "updated_at = ?", "last_error = ?"]
        params: list[Any] = [status, ts, last_error]
        if flight_id is not None:
            sets.append("flight_id = ?")
            params.append(flight_id)
        if report_url is not None:
            sets.append("report_url = ?")
            params.append(report_url)
        if companion_status is not None:
            sets.append("companion_status = ?")
            params.append(companion_status)
        if logs_status is not None:
            sets.append("logs_status = ?")
            params.append(logs_status)
        if status in ("processing", "uploading_companion", "uploading_logs", "done"):
            sets.append("attempts = 0")
            sets.append("next_attempt_at = ?")
            params.append(ts)
        params.append(job_id)
        self._conn.execute(f"UPDATE uploads SET {', '.join(sets)} WHERE id = ?", params)
        self._conn.commit()

    def record_retry(
        self,
        job_id: int,
        error: str,
        *,
        initial_backoff_sec: float,
        max_backoff_sec: float,
        jitter_ratio: float,
        max_attempts: int = 0,
        retry_after_sec: float = 0.0,
        now: float | None = None,
    ) -> tuple[str, float]:
        """Increment attempts and either schedule retry or mark failed.

        ``retry_after_sec`` is the wait the server asked for; it may exceed ``max_backoff_sec``.
        """
        ts = time.time() if now is None else now
        row = self._conn.execute(
            "SELECT attempts, status FROM uploads WHERE id = ?", (job_id,)
        ).fetchone()
        if row is None:
            raise KeyError(f"Upload job {job_id} not found")
        attempts = int(row["attempts"]) + 1
        if max_attempts > 0 and attempts >= max_attempts:
            self._conn.execute(
                """
                UPDATE uploads
                SET status = 'failed', attempts = ?, last_error = ?, updated_at = ?
                WHERE id = ?
                """,
                (attempts, error[:2000], ts, job_id),
            )
            self._conn.commit()
            return "failed", 0.0

        delay = max(
            retry_after_sec,
            compute_backoff(attempts, initial_backoff_sec, max_backoff_sec, jitter_ratio),
        )
        self._conn.execute(
            """
            UPDATE uploads
            SET attempts = ?, last_error = ?, next_attempt_at = ?, updated_at = ?
            WHERE id = ?
            """,
            (attempts, error[:2000], ts + delay, ts, job_id),
        )
        self._conn.commit()
        return str(row["status"]), delay

    def requeue_failed(self, now: float | None = None) -> int:
        ts = time.time() if now is None else now
        cur = self._conn.execute(
            """
            UPDATE uploads
            SET status = CASE
                    WHEN flight_id IS NULL THEN 'queued'
                    WHEN logs_status = 'pending' THEN 'processing'
                    WHEN companion_status = 'pending' THEN 'uploading_companion'
                    ELSE 'processing'
                END,
                attempts = 0,
                next_attempt_at = ?,
                last_error = NULL,
                updated_at = ?
            WHERE status = 'failed'
            """,
            (ts, ts),
        )
        self._conn.commit()
        return cur.rowcount

    def stats(self) -> dict[str, int]:
        counts = {s: 0 for s in VALID_STATUSES}
        rows = self._conn.execute(
            "SELECT status, COUNT(*) AS cnt FROM uploads GROUP BY status"
        ).fetchall()
        for r in rows:
            counts[str(r["status"])] = int(r["cnt"])
        counts["total"] = sum(counts.values())
        return counts

    def list_recent(self, limit: int = 20) -> list[UploadJob]:
        rows = self._conn.execute(
            "SELECT * FROM uploads ORDER BY id DESC LIMIT ?", (limit,)
        ).fetchall()
        return [self._row_to_job(r) for r in rows]

    def get(self, job_id: int) -> UploadJob | None:
        row = self._conn.execute("SELECT * FROM uploads WHERE id = ?", (job_id,)).fetchone()
        return self._row_to_job(row) if row else None
