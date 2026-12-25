from __future__ import annotations

import random
import threading
import time
from pathlib import Path

from fa_sync.queue import UploadQueue, compute_backoff


def test_dedup_and_state_machine(tmp_path: Path) -> None:
    db = tmp_path / "queue.db"
    with UploadQueue(db) as q:
        assert q.enqueue(
            ulog_sha256="sha1",
            ulog_path="/tmp/f1.ulg",
            companion_path="/tmp/b1.mcap",
            companion_sha256="csha1",
            pairing_status="paired",
            manifest={"pairing": {"status": "paired"}},
            now=100.0,
        )
        # Duplicate ulog_sha256 rejected
        assert not q.enqueue(
            ulog_sha256="sha1",
            ulog_path="/tmp/f1_copy.ulg",
            companion_path=None,
            companion_sha256=None,
            pairing_status="unpaired",
            manifest={"pairing": {"status": "unpaired"}},
            now=101.0,
        )
        due = q.claim_due(now=100.0)
        assert len(due) == 1
        job = due[0]
        q.mark_state(job.id, "processing", flight_id="flt-1", report_url="http://x/r", now=102.0)

    # Reopen simulates daemon restart mid-pipeline; flight_id must persist
    with UploadQueue(db) as q:
        due = q.claim_due(now=103.0)
        assert len(due) == 1
        assert due[0].status == "processing"
        assert due[0].flight_id == "flt-1"
        status, delay = q.record_retry(
            due[0].id,
            "temporary error",
            initial_backoff_sec=5.0,
            max_backoff_sec=60.0,
            jitter_ratio=0.0,
            max_attempts=2,
            now=103.0,
        )
        assert status == "processing"
        assert delay == 5.0
        # Not yet due at 105.0
        assert q.claim_due(now=105.0) == []
        # Due at 108.0 -> second failure marks failed
        status2, _ = q.record_retry(
            due[0].id,
            "still failing",
            initial_backoff_sec=5.0,
            max_backoff_sec=60.0,
            jitter_ratio=0.0,
            max_attempts=2,
            now=108.0,
        )
        assert status2 == "failed"
        assert q.stats()["failed"] == 1
        assert q.requeue_failed(now=120.0) == 1
        resumed = q.claim_due(now=120.0)
        assert len(resumed) == 1
        # Resumes at uploading_companion because flight_id exists and companion_status=pending
        assert resumed[0].status == "uploading_companion"


def test_backoff_bounds() -> None:
    rng = random.Random(42)
    assert compute_backoff(1, 5.0, 100.0, 0.0) == 5.0
    assert compute_backoff(2, 5.0, 100.0, 0.0) == 10.0
    assert compute_backoff(20, 5.0, 100.0, 0.0) == 100.0
    jittered = compute_backoff(3, 5.0, 100.0, 0.2, rng=rng)
    assert 16.0 <= jittered <= 24.0


def test_a_new_queue_can_be_opened_by_several_at_once(tmp_path: Path) -> None:
    """The service and `fa-sync status` may both be the first to open the queue."""
    problems: list[Exception] = []

    def open_queue(db: Path, start: threading.Barrier) -> None:
        try:
            start.wait()
            UploadQueue(db).close()
        except Exception as exc:
            problems.append(exc)

    for round_number in range(60):
        start = threading.Barrier(4)
        db = tmp_path / f"{round_number}.db"
        openers = [threading.Thread(target=open_queue, args=(db, start)) for _ in range(4)]
        for opener in openers:
            opener.start()
        for opener in openers:
            opener.join()
    assert problems == []


def test_status_does_not_wait_for_a_service_that_is_writing(tmp_path: Path) -> None:
    with UploadQueue(tmp_path / "q.db") as service:
        service._conn.execute("BEGIN IMMEDIATE")
        started = time.monotonic()
        with UploadQueue(tmp_path / "q.db") as status:
            assert status.stats() is not None
        assert time.monotonic() - started < 5
