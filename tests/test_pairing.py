from __future__ import annotations

from pathlib import Path

from fa_sync.config import PairingConfig
from fa_sync.pairing import build_manifest, pair_artifacts
from fa_sync.watcher import FileCandidate


def _cand(
    name: str,
    kind: str,
    start_ts: float,
    end_ts: float,
    settled_at: float = 100.0,
) -> FileCandidate:
    return FileCandidate(
        path=Path(f"/tmp/{name}"),
        kind=kind,
        size=4096,
        mtime_ns=int(end_ts * 1e9),
        first_seen_mono=settled_at - 10.0,
        last_change_mono=settled_at - 10.0,
        settled_at_mono=settled_at,
        start_ts=start_ts,
        end_ts=end_ts,
    )


def test_ulog_only_skips_grace_wait() -> None:
    u = _cand("f1.ulg", "ulog", 1000.0, 1060.0, settled_at=100.0)
    cfg = PairingConfig(enabled=True, grace_wait_sec=20.0)
    pairs, deferred = pair_artifacts([u], [], cfg, companion_dirs_configured=False, now_mono=100.1)
    assert deferred == []
    assert len(pairs) == 1
    assert pairs[0].status == "disabled"
    assert pairs[0].companion is None


def test_back_to_back_flights_pair_one_to_one() -> None:
    u1 = _cand("f1.ulg", "ulog", 1000.0, 1100.0, settled_at=50.0)
    u2 = _cand("f2.ulg", "ulog", 1110.0, 1210.0, settled_at=50.0)
    c1 = _cand("b1.mcap", "mcap", 995.0, 1105.0, settled_at=50.0)
    c2 = _cand("b2.mcap", "mcap", 1108.0, 1212.0, settled_at=50.0)
    orphan = _cand("orphan.mcap", "mcap", 5000.0, 5050.0, settled_at=50.0)

    cfg = PairingConfig(pad_before_sec=30.0, pad_after_sec=30.0, grace_wait_sec=20.0)
    pairs, deferred = pair_artifacts(
        [u1, u2], [c2, orphan, c1], cfg, companion_dirs_configured=True, now_mono=51.0
    )
    assert deferred == []
    by_ulog = {p.ulog.path.name: p for p in pairs}
    assert by_ulog["f1.ulg"].companion is not None
    assert by_ulog["f1.ulg"].companion.path.name == "b1.mcap"
    assert by_ulog["f1.ulg"].status == "paired"
    assert by_ulog["f2.ulg"].companion is not None
    assert by_ulog["f2.ulg"].companion.path.name == "b2.mcap"
    assert by_ulog["f2.ulg"].status == "paired"


def test_grace_wait_then_unpaired_fallback() -> None:
    u = _cand("f1.ulg", "ulog", 1000.0, 1060.0, settled_at=100.0)
    cfg = PairingConfig(enabled=True, grace_wait_sec=20.0)

    pairs, deferred = pair_artifacts([u], [], cfg, companion_dirs_configured=True, now_mono=110.0)
    assert pairs == []
    assert deferred == [u]

    pairs, deferred = pair_artifacts([u], [], cfg, companion_dirs_configured=True, now_mono=121.0)
    assert deferred == []
    assert len(pairs) == 1
    assert pairs[0].status == "unpaired"
    assert pairs[0].companion is None


def test_zero_duration_point_interval_pairs_within_pad() -> None:
    # On Linux without st_birthtime, freshly written files can have start_ts == end_ts.
    u = _cand("f1.ulg", "ulog", 1000.0, 1000.0, settled_at=100.0)
    c = _cand("b1.mcap", "mcap", 1000.5, 1000.5, settled_at=100.0)
    pairs, deferred = pair_artifacts(
        [u], [c], PairingConfig(pad_before_sec=30.0, pad_after_sec=30.0), True, 101.0
    )
    assert deferred == []
    assert len(pairs) == 1
    assert pairs[0].status == "paired"
    assert pairs[0].companion is not None
    assert pairs[0].companion.path.name == "b1.mcap"


def test_manifest_schema() -> None:
    u = _cand("f1.ulg", "ulog", 1700000000.0, 1700000060.0)
    c = _cand("b1.mcap", "mcap", 1699999995.0, 1700000062.0)
    pairs, _ = pair_artifacts(
        [u], [c], PairingConfig(), companion_dirs_configured=True, now_mono=100.0
    )
    manifest = build_manifest(
        pairs[0],
        ulog_sha256="a" * 64,
        companion_sha256="b" * 64,
        metadata={"vehicle_id": "drone-1", "hostname": "host-1", "firmware": "1.15"},
    )
    assert manifest["schema_version"] == "0.1"
    assert manifest["uploader"]["name"] == "flight-sync"
    assert manifest["vehicle_id"] == "drone-1"
    assert manifest["pairing"]["status"] == "paired"
    assert manifest["pairing"]["overlap_sec"] == 60.0
    assert manifest["artifacts"]["ulog"]["sha256"] == "a" * 64
    assert manifest["artifacts"]["companion"]["kind"] == "mcap"
