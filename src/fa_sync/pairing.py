"""Time-window pairing between PX4 ULogs and optional companion logs."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Any

from . import __version__
from .config import PairingConfig
from .watcher import FileCandidate


@dataclass(frozen=True)
class PairResult:
    """Pairing decision for a settled ULog."""

    ulog: FileCandidate
    companion: FileCandidate | None
    status: str  # "paired" | "unpaired" | "disabled"
    overlap_sec: float | None = None


def _iso_utc(ts: float) -> str:
    return datetime.fromtimestamp(ts, tz=timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def _overlap_seconds(a_start: float, a_end: float, b_start: float, b_end: float) -> float:
    return max(0.0, min(a_end, b_end) - max(a_start, b_start))


def pair_artifacts(
    ulogs: list[FileCandidate],
    companions: list[FileCandidate],
    cfg: PairingConfig,
    companion_dirs_configured: bool,
    now_mono: float,
) -> tuple[list[PairResult], list[FileCandidate]]:
    """Match settled ULogs to companion logs using greedy 1-to-1 best overlap.

    Returns (ready_pairs, deferred_ulogs).
    """
    if not cfg.enabled or not companion_dirs_configured:
        return [PairResult(ulog=u, companion=None, status="disabled") for u in ulogs], []

    # Score all valid (ulog, companion) candidates inside padded window
    candidates: list[tuple[float, float, float, int, int]] = []
    for ui, u in enumerate(ulogs):
        win_start = u.start_ts - cfg.pad_before_sec
        win_end = u.end_ts + cfg.pad_after_sec
        u_mid = 0.5 * (u.start_ts + u.end_ts)
        for ci, c in enumerate(companions):
            if c.end_ts < win_start or c.start_ts > win_end:
                continue
            padded_ov = _overlap_seconds(win_start, win_end, c.start_ts, c.end_ts)
            raw_ov = _overlap_seconds(u.start_ts, u.end_ts, c.start_ts, c.end_ts)
            c_mid = 0.5 * (c.start_ts + c.end_ts)
            candidates.append((raw_ov, padded_ov, -abs(c_mid - u_mid), ui, ci))

    # Highest raw overlap first, then padded overlap, then closest midpoint
    candidates.sort(key=lambda item: (item[0], item[1], item[2]), reverse=True)

    matched_ulogs: dict[int, tuple[int, float]] = {}
    used_companions: set[int] = set()
    for raw_ov, padded_ov, _neg_dist, ui, ci in candidates:
        if ui in matched_ulogs or ci in used_companions:
            continue
        matched_ulogs[ui] = (ci, round(raw_ov if raw_ov > 0 else padded_ov, 3))
        used_companions.add(ci)

    results: list[PairResult] = []
    deferred: list[FileCandidate] = []
    for ui, u in enumerate(ulogs):
        if ui in matched_ulogs:
            ci, ov = matched_ulogs[ui]
            results.append(
                PairResult(ulog=u, companion=companions[ci], status="paired", overlap_sec=ov)
            )
        elif (now_mono - u.settled_at_mono) < cfg.grace_wait_sec:
            deferred.append(u)
        else:
            results.append(PairResult(ulog=u, companion=None, status="unpaired"))

    return results, deferred


def build_manifest(
    pair: PairResult,
    ulog_sha256: str,
    companion_sha256: str | None,
    metadata: dict[str, Any],
    strategy: str = "time_window",
) -> dict[str, Any]:
    """Build the v0.1 lightweight JSON manifest sent alongside uploads."""
    artifacts: dict[str, Any] = {
        "ulog": {
            "filename": pair.ulog.path.name,
            "size_bytes": pair.ulog.size,
            "sha256": ulog_sha256,
        }
    }
    companion_window: list[str] | None = None
    if pair.companion is not None and companion_sha256 is not None:
        artifacts["companion"] = {
            "filename": pair.companion.path.name,
            "kind": pair.companion.kind,
            "size_bytes": pair.companion.size,
            "sha256": companion_sha256,
        }
        companion_window = [_iso_utc(pair.companion.start_ts), _iso_utc(pair.companion.end_ts)]

    return {
        "schema_version": "0.1",
        "uploader": {
            "name": "flight-sync",
            "version": __version__,
        },
        "vehicle_id": metadata.get("vehicle_id"),
        "hostname": metadata.get("hostname"),
        "pairing": {
            "status": pair.status,
            "strategy": strategy,
            "overlap_sec": pair.overlap_sec,
            "ulog_window_utc": [_iso_utc(pair.ulog.start_ts), _iso_utc(pair.ulog.end_ts)],
            "companion_window_utc": companion_window,
        },
        "artifacts": artifacts,
        "metadata": {
            "firmware": metadata.get("firmware"),
            "git_commit": metadata.get("git_commit"),
            "airframe": metadata.get("airframe"),
            "hardware": metadata.get("hardware"),
        },
    }
