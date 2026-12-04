"""Dedicated unit tests for M4 (sequence_window_agg), covering TRAP-42 and TRAP-32."""

from __future__ import annotations

import math
import tempfile
import unittest
from pathlib import Path

from realtime_ctr_feast.core import FeastWalDatabase, TemporalLeakError
from realtime_ctr_feast.event_watermark_intake import (
    AdStreamEvent,
    EventKind,
    WatermarkIntakeService,
)
from realtime_ctr_feast.late_click_quarantine import LateClickQuarantineService
from realtime_ctr_feast.operator_version_router import OperatorVersionSpec
from realtime_ctr_feast.sequence_window_agg import (
    AdServeRequest,
    SequenceWindowAggService,
)
from realtime_ctr_feast.sequence_window_agg.pit_welford_engine import (
    compute_welford_stats,
    scale_dwell_with_welford,
)


def _op_spec(max_seq_len: int = 8, lookback_ms: int = 600_000) -> OperatorVersionSpec:
    return OperatorVersionSpec(
        operator_name="ctr_seq_v1",
        version_tag="v1.0.0",
        effective_from_ms=1_000_000,
        effective_to_ms=5_000_000,
        lookback_ms=lookback_ms,
        max_seq_len=max_seq_len,
        recency_half_life_ms=120_000,
        dwell_clip_z=4.0,
        prior_strength_m=20.0,
        config_hash="hash_test_v1",
    )


def _ev(
    eid: str,
    ts_ms: int,
    dwell_ms: float,
    kind: EventKind = EventKind.IMPRESSION,
    user_id: str = "u_pit",
    ad_id: str = "ad_1",
) -> AdStreamEvent:
    return AdStreamEvent(
        event_id=eid,
        channel_id="feed_main",
        user_id=user_id,
        ad_id=ad_id,
        campaign_id="cmp_1",
        advertiser_id="adv_1",
        category_id="cat_1",
        event_kind=kind,
        event_ts_ms=ts_ms,
        ingest_ts_ms=ts_ms + 10,
        dwell_ms=dwell_ms,
        bid_cpm=10.0,
    )


class TestSequenceWindowAgg(unittest.TestCase):
    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        self.db = FeastWalDatabase(Path(self._tmp.name) / "m4.sqlite3")
        self.intake = WatermarkIntakeService(self.db, allowed_lateness_ms=300_000)
        self.quarantine = LateClickQuarantineService(self.db)
        self.svc = SequenceWindowAggService(self.intake, self.quarantine)

    def tearDown(self) -> None:
        self.db.close()
        self._tmp.cleanup()

    def test_point_in_time_blocks_future_and_simultaneous_events_trap42(self) -> None:
        """TRAP-42: Events with event_ts_ms >= request_ts_ms are strictly blocked from features."""
        self.intake.ingest_events(
            [
                _ev("past_imp", 1_500_000, 1000.0, EventKind.IMPRESSION),
                _ev("equal_clk", 1_600_000, 9999.0, EventKind.CLICK),
                _ev("future_clk", 1_650_000, 8888.0, EventKind.CLICK),
            ]
        )
        req = AdServeRequest("r1", "u_pit", "ad_1", "cmp_1", "adv_1", "cat_1", 1_600_000)
        pit, feats = self.svc.compute_request_features(req, _op_spec())

        self.assertEqual(pit.event_ids, ("past_imp",))
        self.assertEqual(feats.click_count, 0)
        self.assertEqual(feats.impression_count, 1)
        self.assertEqual(feats.future_leak_blocked_count, 2)

        with self.assertRaises(TemporalLeakError):
            self.svc.compute_request_features(req, _op_spec(), strict_raise_on_leak=True)

    def test_welford_large_offset_numerical_stability_trap32(self) -> None:
        """TRAP-32: Welford recurrence preserves exact variance under 1e9 baseline offsets."""
        offset = 1_000_000_000.0
        values = [offset + 1.0, offset + 2.0, offset + 3.0]
        stats, scaled = scale_dwell_with_welford(values, clip_z=4.0)
        self.assertAlmostEqual(stats.mean, offset + 2.0, places=6)
        self.assertAlmostEqual(stats.variance, 2.0 / 3.0, places=9)
        self.assertAlmostEqual(scaled[1], 0.0, places=9)
        self.assertAlmostEqual(scaled[0], -scaled[2], places=9)
        self.assertTrue(all(math.isfinite(z) for z in scaled))

    def test_welford_constant_sequence_zero_variance_safe_trap32(self) -> None:
        """TRAP-32: Identical dwell values yield finite 0.0 Z-scores without ZeroDivisionError."""
        stats, scaled = scale_dwell_with_welford([2500.0, 2500.0, 2500.0])
        self.assertEqual(stats.variance, 0.0)
        self.assertEqual(stats.std, 0.0)
        self.assertEqual(scaled, (0.0, 0.0, 0.0))

    def test_quarantined_clicks_excluded_from_online_sequence(self) -> None:
        """Quarantined delayed clicks are audited and never counted in online click totals."""
        self.intake.ingest_events(
            [
                _ev("ok_1", 1_500_000, 1000.0, EventKind.IMPRESSION),
                _ev("ok_2", 1_900_000, 2000.0, EventKind.IMPRESSION),
            ]
        )
        # Watermark is now 1_900_000; event at 1_520_000 is late (>300s behind)
        summary = self.intake.ingest_events(
            [_ev("late_clk", 1_520_000, 5000.0, EventKind.CLICK)]
        )
        self.quarantine.quarantine_events(summary.late_events)

        req = AdServeRequest("r2", "u_pit", "ad_1", "cmp_1", "adv_1", "cat_1", 1_950_000)
        _, feats = self.svc.compute_request_features(req, _op_spec(lookback_ms=600_000))
        self.assertEqual(feats.click_count, 0)
        self.assertEqual(feats.quarantined_excluded_count, 1)

    def test_lookback_window_and_max_seq_len_truncation(self) -> None:
        """Events older than lookback_ms are dropped and sequences truncate to most recent max_seq_len."""
        self.intake.ingest_events(
            [
                _ev("too_old", 1_000_000, 100.0),
                _ev("in_1", 1_510_000, 200.0),
                _ev("in_2", 1_520_000, 300.0),
                _ev("in_3", 1_530_000, 400.0),
            ]
        )
        req = AdServeRequest("r3", "u_pit", "ad_1", "cmp_1", "adv_1", "cat_1", 1_600_000)
        pit, feats = self.svc.compute_request_features(req, _op_spec(max_seq_len=2, lookback_ms=200_000))
        self.assertEqual(pit.event_ids, ("in_2", "in_3"))
        self.assertEqual(feats.seq_len, 2)

    def test_empty_user_history_returns_zero_stats(self) -> None:
        """Unseen user produces empty sequence, raw_ctr=None, and finite zero Welford stats."""
        stats = compute_welford_stats([])
        self.assertEqual(stats.count, 0)
        req = AdServeRequest("r4", "u_ghost", "ad_1", "cmp_1", "adv_1", "cat_1", 1_600_000)
        _, feats = self.svc.compute_request_features(req, _op_spec())
        self.assertEqual(feats.seq_len, 0)
        self.assertIsNone(feats.raw_ctr)
        self.assertEqual(feats.scaled_dwell_seq, ())
