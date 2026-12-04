"""Dedicated unit tests for M1 (event_watermark_intake), including TRAP-23 half-open bucketing."""

from __future__ import annotations

import tempfile
import unittest
from pathlib import Path

from realtime_ctr_feast.core import FeastWalDatabase, WatermarkRegressionError
from realtime_ctr_feast.event_watermark_intake import (
    AdStreamEvent,
    EventKind,
    WatermarkIntakeService,
)
from realtime_ctr_feast.event_watermark_intake.watermark_bucketer import (
    compute_half_open_bucket,
    partition_events_into_buckets,
    slice_half_open_range,
)


def _make_event(
    event_id: str,
    ts_ms: int,
    kind: EventKind = EventKind.IMPRESSION,
    channel: str = "feed_main",
    user_id: str = "u_1",
) -> AdStreamEvent:
    return AdStreamEvent(
        event_id=event_id,
        channel_id=channel,
        user_id=user_id,
        ad_id="ad_1",
        campaign_id="cmp_1",
        advertiser_id="adv_1",
        category_id="cat_1",
        event_kind=kind,
        event_ts_ms=ts_ms,
        ingest_ts_ms=ts_ms + 50,
        dwell_ms=1500.0,
        bid_cpm=14.0,
    )


class TestEventWatermarkIntake(unittest.TestCase):
    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        self.db = FeastWalDatabase(Path(self._tmp.name) / "m1.sqlite3")
        self.svc = WatermarkIntakeService(
            self.db, bucket_size_ms=60_000, allowed_lateness_ms=120_000
        )

    def tearDown(self) -> None:
        self.db.close()
        self._tmp.cleanup()

    def test_half_open_boundary_no_double_count_trap23(self) -> None:
        """TRAP-23: Boundary timestamp t == win_end belongs strictly to next bucket [win_end, win_end+size)."""
        b_before = compute_half_open_bucket(1700000099999, 60_000)
        b_exact = compute_half_open_bucket(1700000100000, 60_000)
        self.assertEqual(b_before.end_ms, b_exact.start_ms)
        self.assertFalse(b_before.contains(1700000100000))
        self.assertTrue(b_exact.contains(1700000100000))

        ev_left = _make_event("e_left", 1700000099999)
        ev_bound = _make_event("e_bound", 1700000100000)
        self.svc.ingest_events([ev_left, ev_bound])

        left_slice = self.svc.fetch_bucket_events("feed_main", b_before.start_ms, b_before.end_ms)
        right_slice = self.svc.fetch_bucket_events("feed_main", b_exact.start_ms, b_exact.end_ms)
        self.assertEqual([e.event_id for e in left_slice], ["e_left"])
        self.assertEqual([e.event_id for e in right_slice], ["e_bound"])

    def test_partition_events_disjoint_buckets(self) -> None:
        """Events partitioned across adjacent 60s windows sum to exact input count."""
        events = [
            _make_event("e1", 120_000),
            _make_event("e2", 179_999),
            _make_event("e3", 180_000),
            _make_event("e4", 239_999),
        ]
        grouped = partition_events_into_buckets(events, 60_000)
        self.assertEqual(len(grouped), 2)
        self.assertEqual(sum(len(v) for v in grouped.values()), 4)
        sliced = slice_half_open_range(events, 120_000, 180_000)
        self.assertEqual([e.event_id for e in sliced], ["e1", "e2"])

    def test_monotonic_watermark_advancement_and_late_separation(self) -> None:
        """Watermark advances monotonically and separates clicks behind watermark - allowed_lateness."""
        summary = self.svc.ingest_events(
            [
                _make_event("e1", 1_000_000),
                _make_event("e2", 1_200_000),
                _make_event("e3_late", 1_050_000, kind=EventKind.CLICK),
            ]
        )
        self.assertEqual(summary.channel_watermarks["feed_main"], 1_200_000)
        self.assertEqual([e.event_id for e in summary.accepted_events], ["e1", "e2"])
        self.assertEqual(len(summary.late_events), 1)
        late_ev, wm_at_arrival = summary.late_events[0]
        self.assertEqual(late_ev.event_id, "e3_late")
        self.assertEqual(wm_at_arrival, 1_200_000)

    def test_explicit_watermark_regression_rejected(self) -> None:
        """Explicitly lowering a channel watermark raises WatermarkRegressionError."""
        self.svc.set_channel_watermark("feed_main", 500_000)
        cp = self.svc.get_checkpoint("feed_main")
        self.assertIsNotNone(cp)
        assert cp is not None
        self.assertEqual(cp.watermark_ms, 500_000)
        with self.assertRaises(WatermarkRegressionError):
            self.svc.set_channel_watermark("feed_main", 499_999)

    def test_duplicate_event_idempotency(self) -> None:
        """Re-ingesting an already accepted event ID is safely deduplicated."""
        ev = _make_event("dup_1", 1_000_000)
        first = self.svc.ingest_events([ev])
        second = self.svc.ingest_events([ev])
        self.assertEqual(len(first.accepted_events), 1)
        self.assertEqual(len(second.accepted_events), 0)
        self.assertEqual(second.duplicate_event_ids, ("dup_1",))

    def test_multi_channel_watermarks_independent(self) -> None:
        """Independent channels maintain separate watermarks and checkpoints in SQLite WAL."""
        self.svc.ingest_events(
            [
                _make_event("c1_a", 2_000_000, channel="feed_main"),
                _make_event("c2_a", 1_000_000, channel="video_splash"),
            ]
        )
        checkpoints = self.svc.list_checkpoints()
        self.assertEqual(checkpoints["feed_main"].watermark_ms, 2_000_000)
        self.assertEqual(checkpoints["video_splash"].watermark_ms, 1_000_000)
        self.assertEqual(self.db.journal_mode(), "wal")
