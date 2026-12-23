"""Core sync engine loop coordinating watcher, pairing, queue, sink, and notifications."""

from __future__ import annotations

import logging
import signal
import time
from pathlib import Path
from typing import Any

from .client import ApiSink, DryRunSink, SinkError
from .config import Config
from .metadata import discover_metadata, sha256_file
from .pairing import build_manifest, pair_artifacts
from .queue import UploadJob, UploadQueue
from .watcher import DirectoryWatcher
from .webhook import send_webhook

log = logging.getLogger("fa_sync.daemon")


def build_sink(cfg: Config) -> ApiSink | DryRunSink:
    if cfg.sink.mode == "dry_run":
        return DryRunSink(cfg.sink, cfg.pairing)
    return ApiSink(cfg.sink, cfg.pairing)


class SyncEngine:
    """Thin capture -> pair -> queue -> upload engine."""

    def __init__(
        self, cfg: Config, queue: UploadQueue | None = None, sink: Any | None = None
    ) -> None:
        self.cfg = cfg
        self.watcher = DirectoryWatcher(cfg.watch)
        self.queue = queue if queue is not None else UploadQueue(cfg.agent.state_db)
        self._owns_queue = queue is None
        self.sink = sink if sink is not None else build_sink(cfg)
        self._stop = False
        self._hash_cache: dict[tuple[str, int, int], str] = {}

    def close(self) -> None:
        if self._owns_queue:
            self.queue.close()

    def _cached_sha256(self, path: Path, size: int, mtime_ns: int) -> str:
        key = (str(path), size, mtime_ns)
        cached = self._hash_cache.get(key)
        if cached is not None:
            return cached
        digest = sha256_file(path)
        self._hash_cache[key] = digest
        return digest

    def _handle_failure(self, job: UploadJob, exc: Exception) -> None:
        retryable = exc.retryable if isinstance(exc, SinkError) else True
        if isinstance(exc, FileNotFoundError) and exc.filename:
            # Deleted before upload. If the folder is gone too, a drive may just not be mounted.
            retryable = not Path(exc.filename).parent.is_dir()
        if not retryable:
            self.queue.mark_state(job.id, "failed", last_error=str(exc)[:2000])
            log.error(
                "upload permanently failed",
                extra={"job_id": job.id, "status": job.status, "error": str(exc)},
            )
            return

        new_status, delay = self.queue.record_retry(
            job.id,
            str(exc),
            initial_backoff_sec=self.cfg.retry.initial_backoff_sec,
            max_backoff_sec=self.cfg.retry.max_backoff_sec,
            jitter_ratio=self.cfg.retry.jitter_ratio,
            max_attempts=self.cfg.retry.max_attempts,
            retry_after_sec=exc.retry_after_sec if isinstance(exc, SinkError) else 0.0,
        )
        if new_status == "failed":
            log.error(
                "upload exhausted max retries",
                extra={"job_id": job.id, "error": str(exc)},
            )
        else:
            log.warning(
                "upload failed; scheduled retry",
                extra={
                    "job_id": job.id,
                    "stage": new_status,
                    "retry_in_sec": round(delay, 1),
                    "error": str(exc),
                },
            )

    def _notify_done(self, job: UploadJob, flight_id: str, report_url: str | None) -> None:
        if self.cfg.notify.print_report_url and report_url:
            print(report_url, flush=True)
        if self.cfg.notify.webhook_url:
            manifest = job.manifest
            payload = {
                "flight_id": flight_id,
                "report_url": report_url,
                "vehicle_id": manifest.get("vehicle_id"),
                "pairing_status": job.pairing_status,
                "ulog_sha256": job.ulog_sha256,
            }
            send_webhook(
                self.cfg.notify.webhook_url,
                payload,
                timeout_sec=self.cfg.notify.webhook_timeout_sec,
            )

    def _enqueue_settled(self, now_mono: float) -> tuple[int, int, int]:
        ulogs, companions, pending = self.watcher.scan(now_mono=now_mono)
        known_paths = self.queue.known_paths()
        known_comp_shas = self.queue.known_companion_shas()

        # Skip already-enqueued files before pairing so old companions don't steal new flights
        fresh_ulogs = []
        for u in ulogs:
            if str(u.path) in known_paths:
                continue
            digest = self._cached_sha256(u.path, u.size, u.mtime_ns)
            if self.queue.has_ulog_sha(digest):
                continue
            fresh_ulogs.append(u)

        fresh_companions = []
        for c in companions:
            if str(c.path) in known_paths:
                continue
            c_digest = self._cached_sha256(c.path, c.size, c.mtime_ns)
            if c_digest in known_comp_shas:
                continue
            fresh_companions.append(c)

        pairs, deferred = pair_artifacts(
            fresh_ulogs,
            fresh_companions,
            self.cfg.pairing,
            companion_dirs_configured=bool(self.cfg.watch.companion_dirs),
            now_mono=now_mono,
        )

        enqueued = 0
        for pair in pairs:
            ulog_sha = self._cached_sha256(pair.ulog.path, pair.ulog.size, pair.ulog.mtime_ns)
            comp_sha = (
                self._cached_sha256(
                    pair.companion.path, pair.companion.size, pair.companion.mtime_ns
                )
                if pair.companion is not None
                else None
            )
            meta = discover_metadata(self.cfg.agent.vehicle_id, pair.ulog.path)
            manifest = build_manifest(
                pair,
                ulog_sha256=ulog_sha,
                companion_sha256=comp_sha,
                metadata=meta,
                strategy=self.cfg.pairing.strategy,
            )
            inserted = self.queue.enqueue(
                ulog_sha256=ulog_sha,
                ulog_path=str(pair.ulog.path),
                companion_path=str(pair.companion.path) if pair.companion else None,
                companion_sha256=comp_sha,
                pairing_status=pair.status,
                manifest=manifest,
            )
            if inserted:
                enqueued += 1
                log.info(
                    "enqueued flight",
                    extra={
                        "ulog": pair.ulog.path.name,
                        "companion": pair.companion.path.name if pair.companion else None,
                        "pairing": pair.status,
                        "overlap_sec": pair.overlap_sec,
                    },
                )
        settling = sum(reason.startswith("settling") for reason in pending.values())
        return enqueued, len(deferred), settling

    def _process_job(self, job: UploadJob) -> bool:
        """Advance one queued job through the upload state machine. Returns True if completed."""
        flight_id = job.flight_id
        report_url = job.report_url
        has_companion = job.companion_path is not None
        need_ready = (
            has_companion or self.cfg.sink.wait_for_ready or isinstance(self.sink, DryRunSink)
        )

        try:
            if job.status in ("queued", "uploading_ulog"):
                self.queue.mark_state(job.id, "uploading_ulog")
                result = self.sink.upload_ulog(
                    Path(job.ulog_path),
                    ulog_sha256=job.ulog_sha256,
                    manifest=job.manifest,
                )
                flight_id = result.flight_id
                report_url = result.report_url or report_url

                if not need_ready:
                    # DryRunSink always sets need_ready=True to write manifest.json.
                    self.queue.mark_state(
                        job.id,
                        "done",
                        flight_id=flight_id,
                        report_url=report_url,
                        companion_status="none",
                    )
                    log.info(
                        "flight uploaded",
                        extra={
                            "job_id": job.id,
                            "flight_id": flight_id,
                            "pairing": job.pairing_status,
                        },
                    )
                    self._notify_done(job, flight_id, report_url)
                    return True

                self.queue.mark_state(
                    job.id,
                    "processing",
                    flight_id=flight_id,
                    report_url=report_url,
                )
                job = self.queue.get(job.id) or job

            if job.status == "processing":
                assert flight_id is not None
                self.sink.poll_ready(flight_id)
                if has_companion or isinstance(self.sink, DryRunSink):
                    self.queue.mark_state(job.id, "uploading_companion", flight_id=flight_id)
                    job = self.queue.get(job.id) or job
                else:
                    self.queue.mark_state(
                        job.id,
                        "done",
                        flight_id=flight_id,
                        report_url=report_url,
                        companion_status="none",
                    )
                    log.info(
                        "flight uploaded and ready",
                        extra={
                            "job_id": job.id,
                            "flight_id": flight_id,
                            "pairing": job.pairing_status,
                        },
                    )
                    self._notify_done(job, flight_id, report_url)
                    return True

            if job.status == "uploading_companion":
                assert flight_id is not None
                comp_path = Path(job.companion_path) if job.companion_path else None
                comp_status = self.sink.upload_companion(flight_id, comp_path, job.manifest)
                self.queue.mark_state(
                    job.id,
                    "done",
                    flight_id=flight_id,
                    report_url=report_url,
                    companion_status=comp_status,
                )
                log.info(
                    "flight upload complete",
                    extra={
                        "job_id": job.id,
                        "flight_id": flight_id,
                        "pairing": job.pairing_status,
                        "companion_status": comp_status,
                    },
                )
                self._notify_done(job, flight_id, report_url)
                return True

        except Exception as exc:
            self._handle_failure(job, exc)
            return False

        return False

    def run_once(self, now_mono: float | None = None) -> dict[str, int]:
        """Execute one scan, pairing, enqueue, and queue-processing pass."""
        now = time.monotonic() if now_mono is None else now_mono
        enqueued, deferred, settling = self._enqueue_settled(now)
        due = self.queue.claim_due()
        completed = 0
        for job in due:
            if self._stop:
                break
            if self._process_job(job):
                completed += 1
        return {
            "enqueued": enqueued,
            "deferred": deferred,
            "settling": settling,
            "attempted": len(due),
            "completed": completed,
        }

    def run_until_settled(self) -> dict[str, int]:
        """Repeat run_once until no file is still settling or waiting for its companion.

        A single scan cannot tell whether a file is still being written, so it never uploads
        anything unless settle_sec is 0. Files that keep changing are left for the next call.
        """
        limit = self.cfg.watch.settle_sec + self.cfg.pairing.grace_wait_sec
        deadline = time.monotonic() + limit + 2.0
        total = self.run_once()
        while (total["settling"] or total["deferred"]) and not self._stop:
            # Uploads take time too, so the last pass comes after the deadline, not before it.
            last = time.monotonic() >= deadline
            time.sleep(min(1.0, max(0.05, self.cfg.watch.settle_sec / 4)))
            step = self.run_once()
            for key in ("enqueued", "attempted", "completed"):
                total[key] += step[key]
            total["settling"], total["deferred"] = step["settling"], step["deferred"]
            if last:
                break
        return total

    def stop(self) -> None:
        self._stop = True

    def run_forever(self) -> None:
        """Run daemon loop until SIGINT/SIGTERM."""
        prev_int = signal.getsignal(signal.SIGINT)
        prev_term = signal.getsignal(signal.SIGTERM)

        def _handle_sig(signum: int, _frame: Any) -> None:
            log.info("received shutdown signal", extra={"signal": signum})
            self._stop = True

        signal.signal(signal.SIGINT, _handle_sig)
        signal.signal(signal.SIGTERM, _handle_sig)
        log.info(
            "fa-sync daemon started",
            extra={
                "mode": self.cfg.sink.mode,
                "px4_dirs": [str(p) for p in self.cfg.watch.px4_dirs],
                "companion_dirs": [str(p) for p in self.cfg.watch.companion_dirs],
                "scan_interval_sec": self.cfg.agent.scan_interval_sec,
            },
        )
        try:
            while not self._stop:
                self.run_once()
                deadline = time.monotonic() + self.cfg.agent.scan_interval_sec
                while not self._stop and time.monotonic() < deadline:
                    time.sleep(min(0.25, max(0.01, deadline - time.monotonic())))
        finally:
            signal.signal(signal.SIGINT, prev_int)
            signal.signal(signal.SIGTERM, prev_term)
            log.info("fa-sync daemon stopped")
