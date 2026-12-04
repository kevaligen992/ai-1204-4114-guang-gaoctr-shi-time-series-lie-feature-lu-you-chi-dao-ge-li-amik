"""Dedicated unit tests for M2 (late_click_quarantine)."""

from __future__ import annotations

import tempfile
import unittest
from pathlib import Path

from realtime_ctr_feast.core import FeastWalDatabase
from realtime_ctr_feast.event_watermark_intake import AdStreamEvent, EventKind
from realtime_ctr_feast.late_click_quarantine import (
    LateClickQuarantineService,
    QuarantineReason,
)
from realtime_ctr_feast.late_click_quarantine.quarantine_policy import (
    compute_attribution_decay_weight,
)


def _late_event(
    event_id: str,
    event_ts_ms: int,
    kind: EventKind = EventKind.CLICK,
    user_id: str = "u_q1",
    channel_id: str = "feed_main",
) -> AdStreamEvent:
    return AdStreamEvent(
        event_id=event_id,
        channel_id=channel_id,
        user_id=user_id,
        ad_id="ad_q1",
        campaign_id="cmp_q1",
        advertiser_id="adv_q1",
        category_id="cat_q1",
        event_kind=kind,
        event_ts_ms=event_ts_ms,
        ingest_ts_ms=event_ts_ms + 500_000,
        dwell_ms=4200.0,
        bid_cpm=16.0,
    )


class TestLateClickQuarantine(unittest.TestCase):
    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        self.db = FeastWalDatabase(Path(self._tmp.name) / "m2.sqlite3")
        self.svc = LateClickQuarantineService(self.db, max_replay_lag_ms=3_600_000)

    def tearDown(self) -> None:
        self.db.close()
        self._tmp.cleanup()

    def test_delayed_click_classified_as_eligible_backfill(self) -> None:
        """Delayed attribution clicks within replay horizon are quarantined and backfill-eligible."""
        ev = _late_event("late_clk_1", 1_000_000, kind=EventKind.CLICK)
        records = self.svc.quarantine_events([(ev, 1_500_000)])
        self.assertEqual(len(records), 1)
        rec = records[0]
        self.assertEqual(rec.quarantine_reason, QuarantineReason.DELAYED_ATTRIBUTION_CLICK)
        self.assertEqual(rec.lateness_ms, 500_000)
        self.assertTrue(rec.backfill_eligible)
        self.assertFalse(rec.replayed_offline)

    def test_severely_expired_click_marked_drop_expired(self) -> None:
        """Events older than max_replay_lag_ms are marked expired and ineligible for backfill."""
        ev = _late_event("expired_clk_1", 1_000_000, kind=EventKind.CLICK)
        records = self.svc.quarantine_events([(ev, 10_000_000)])
        self.assertEqual(len(records), 1)
        self.assertEqual(
            records[0].quarantine_reason,
            QuarantineReason.EXPIRED_BEYOND_REPLAY_HORIZON,
        )
        self.assertFalse(records[0].backfill_eligible)

    def test_late_impression_echo_reason_and_decay_monotonicity(self) -> None:
        """Late impressions receive LATE_IMPRESSION_ECHO and decay weights decrease with lag."""
        ev = _late_event("late_imp_1", 1_000_000, kind=EventKind.IMPRESSION)
        records = self.svc.quarantine_events([(ev, 1_300_000)])
        self.assertEqual(records[0].quarantine_reason, QuarantineReason.LATE_IMPRESSION_ECHO)
        w_short = compute_attribution_decay_weight(60_000)
        w_long = compute_attribution_decay_weight(3_600_000)
        self.assertGreater(w_short, w_long)
        self.assertAlmostEqual(w_long, 0.5, places=6)

    def test_online_serving_isolation_filter_strips_quarantined_ids(self) -> None:
        """filter_online_events removes quarantined IDs so late clicks never enter serving state."""
        late_ev = _late_event("q_ev_1", 1_000_000, user_id="u_iso")
        fresh_ev = _late_event("ok_ev_2", 1_400_000, user_id="u_iso")
        self.svc.quarantine_events([(late_ev, 1_500_000)])
        clean, excluded = self.svc.filter_online_events("u_iso", [late_ev, fresh_ev])
        self.assertEqual([e.event_id for e in clean], ["ok_ev_2"])
        self.assertEqual(excluded, ["q_ev_1"])

    def test_mark_offline_replayed_updates_only_eligible_pending(self) -> None:
        """Marking offline replay updates eligible clicks and skips expired drops."""
        e_elig = _late_event("q_elig", 1_000_000)
        e_exp = _late_event("q_exp", 100_000)
        self.svc.quarantine_events([(e_elig, 1_500_000), (e_exp, 10_000_000)])
        updated = self.svc.mark_offline_replayed(["q_elig", "q_exp"])
        self.assertEqual(updated, 1)
        pending = self.svc.list_quarantined(only_pending_backfill=True)
        self.assertEqual(pending, [])

    def test_audit_snapshot_aggregates_channels_and_reasons(self) -> None:
        """Audit snapshot accurately summarizes total, pending, replayed, expired, and max lateness."""
        self.svc.quarantine_events(
            [
                (_late_event("q1", 1_000_000, channel_id="ch_a"), 1_600_000),
                (_late_event("q2", 1_000_000, channel_id="ch_b"), 8_000_000),
            ]
        )
        self.svc.mark_offline_replayed(["q1"])
        snap = self.svc.get_audit_snapshot()
        self.assertEqual(snap.total_quarantined, 2)
        self.assertEqual(snap.replayed_count, 1)
        self.assertEqual(snap.expired_drop_count, 1)
        self.assertEqual(snap.max_lateness_ms, 7_000_000)
        self.assertEqual(snap.by_channel, {"ch_a": 1, "ch_b": 1})
