"""Dedicated unit tests for M7 (feast_lineage_log)."""

from __future__ import annotations

import json
import tempfile
import unittest
from pathlib import Path

from realtime_ctr_feast.coldstart_prior_fill import ColdStartPriorFillService
from realtime_ctr_feast.core import FeastError, FeastWalDatabase
from realtime_ctr_feast.ctr_batch_packager import CtrBatchPackagerService
from realtime_ctr_feast.event_watermark_intake import (
    AdStreamEvent,
    EventKind,
    WatermarkIntakeService,
)
from realtime_ctr_feast.feast_lineage_log import FeastLineageLogService
from realtime_ctr_feast.late_click_quarantine import LateClickQuarantineService
from realtime_ctr_feast.operator_version_router import (
    OperatorVersionRouterService,
    OperatorVersionSpec,
)
from realtime_ctr_feast.sequence_window_agg import (
    AdServeRequest,
    SequenceWindowAggService,
)


class TestFeastLineageLog(unittest.TestCase):
    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        self.tmp_path = Path(self._tmp.name)
        self.db = FeastWalDatabase(self.tmp_path / "m7.sqlite3")
        self.intake = WatermarkIntakeService(self.db, allowed_lateness_ms=100_000)
        self.quarantine = LateClickQuarantineService(self.db)
        self.router = OperatorVersionRouterService(self.db)
        self.seq = SequenceWindowAggService(self.intake, self.quarantine)
        self.cold = ColdStartPriorFillService(self.db)
        self.packager = CtrBatchPackagerService(self.router, self.seq, self.cold)
        self.manifest_path = self.tmp_path / "lineage_manifest.json"
        self.svc = FeastLineageLogService(
            db=self.db,
            intake_service=self.intake,
            quarantine_service=self.quarantine,
            router_service=self.router,
            manifest_path=self.manifest_path,
        )
        self.router.register_version(
            OperatorVersionSpec("ctr_seq_v1", "v1.0.0", 1_000_000, 3_000_000, 600_000, 8, 120_000, 4.0, 20.0),
            activate=True,
        )

    def tearDown(self) -> None:
        self.db.close()
        self._tmp.cleanup()

    def _event(self, eid: str, ts_ms: int, kind: EventKind = EventKind.IMPRESSION) -> AdStreamEvent:
        return AdStreamEvent(
            eid, "feed_main", "u_lin", "ad_1", "cmp_1", "adv_1", "cat_1",
            kind, ts_ms, ts_ms + 5, 1200.0, 10.0,
        )

    def test_lineage_commit_captures_watermarks_quarantine_and_version(self) -> None:
        """Recording batch lineage propagates M1 watermarks, M2 quarantine count, and M3 version."""
        summary = self.intake.ingest_events(
            [
                self._event("e1", 1_500_000),
                self._event("e2_late", 1_300_000, EventKind.CLICK),
            ]
        )
        self.quarantine.quarantine_events(summary.late_events)

        req = [AdServeRequest("r1", "u_lin", "ad_1", "cmp_1", "adv_1", "cat_1", 1_550_000)]
        batch = self.packager.assemble_batch("ctr_seq_v1", req, batch_id="batch_lin_1")
        commit = self.svc.record_batch_lineage(batch, created_at_ms=1_550_100)

        self.assertEqual(commit.batch_id, "batch_lin_1")
        self.assertEqual(commit.operator_version, "v1.0.0")
        self.assertEqual(commit.watermarks_snapshot["feed_main"], 1_500_000)
        self.assertEqual(commit.quarantine_snapshot["total_quarantined"], 1)
        self.assertEqual(commit.quarantined_excluded_count, 1)

    def test_chained_lineage_hash_and_diff_across_version_switch(self) -> None:
        """Lineage diff accurately reports watermark advancement, quarantine growth, and version change."""
        self.intake.ingest_events([self._event("e1", 1_500_000)])
        req = [AdServeRequest("r1", "u_lin", "ad_1", "cmp_1", "adv_1", "cat_1", 1_550_000)]
        b1 = self.packager.assemble_batch("ctr_seq_v1", req, batch_id="b_01")
        c1 = self.svc.record_batch_lineage(b1, created_at_ms=1_550_100)

        s2 = self.intake.ingest_events(
            [self._event("e2", 1_800_000), self._event("e3_late", 1_550_000, EventKind.CLICK)]
        )
        self.quarantine.quarantine_events(s2.late_events)
        self.router.register_version(
            OperatorVersionSpec("ctr_seq_v1", "v2.0.0", 3_000_000, 6_000_000, 600_000, 8, 240_000, 4.0, 30.0),
            activate=True,
        )
        b2 = self.packager.assemble_batch("ctr_seq_v1", req, batch_id="b_02")
        c2 = self.svc.record_batch_lineage(b2, created_at_ms=1_850_100)

        self.assertEqual(c2.prev_lineage_hash, c1.lineage_hash)
        diff = self.svc.diff_batches("b_01", "b_02")
        self.assertTrue(diff.operator_version_changed)
        self.assertTrue(diff.config_hash_changed)
        self.assertEqual(diff.watermark_deltas_ms["feed_main"], 300_000)
        self.assertEqual(diff.quarantine_total_delta, 1)

    def test_verify_audit_chain_detects_sqlite_tampering(self) -> None:
        """Tampering with a persisted lineage commit breaks hash-chain verification."""
        self.intake.ingest_events([self._event("e1", 1_500_000)])
        req = [AdServeRequest("r1", "u_lin", "ad_1", "cmp_1", "adv_1", "cat_1", 1_550_000)]
        b1 = self.packager.assemble_batch("ctr_seq_v1", req, batch_id="b_ok")
        self.svc.record_batch_lineage(b1, created_at_ms=1_550_100)
        self.assertTrue(self.svc.verify_audit_chain().chain_valid)

        with self.db.transaction() as conn:
            conn.execute(
                "UPDATE feast_lineage_commits SET operator_version = 'v9.9.9' WHERE batch_id = ?",
                ("b_ok",),
            )
        audit = self.svc.verify_audit_chain()
        self.assertFalse(audit.chain_valid)
        self.assertEqual(audit.broken_batch_ids, ("b_ok",))

    def test_atomic_manifest_written_on_commit(self) -> None:
        """Each lineage commit atomically refreshes the JSON manifest file."""
        self.intake.ingest_events([self._event("e1", 1_500_000)])
        req = [AdServeRequest("r1", "u_lin", "ad_1", "cmp_1", "adv_1", "cat_1", 1_550_000)]
        b1 = self.packager.assemble_batch("ctr_seq_v1", req, batch_id="b_manifest")
        c1 = self.svc.record_batch_lineage(b1, created_at_ms=1_550_100)

        self.assertTrue(self.manifest_path.is_file())
        manifest = json.loads(self.manifest_path.read_text(encoding="utf-8"))
        self.assertEqual(manifest["total_commits"], 1)
        self.assertTrue(manifest["chain_valid"])
        self.assertEqual(manifest["head_lineage_hash"], c1.lineage_hash)

    def test_list_commits_limit_and_lookup(self) -> None:
        """list_commits(limit=1) returns the most recent commit and lookup returns exact record."""
        req = [AdServeRequest("r1", "u_lin", "ad_1", "cmp_1", "adv_1", "cat_1", 1_550_000)]
        for idx in range(3):
            b = self.packager.assemble_batch("ctr_seq_v1", req, batch_id=f"b_{idx}")
            self.svc.record_batch_lineage(b, created_at_ms=1_550_000 + idx)
        latest_only = self.svc.list_commits(limit=1)
        self.assertEqual(len(latest_only), 1)
        self.assertEqual(latest_only[0].batch_id, "b_2")
        self.assertIsNotNone(self.svc.get_commit_by_batch_id("b_1"))

    def test_diff_unknown_batch_raises_feast_error(self) -> None:
        """Diffing non-existent batch IDs raises FeastError."""
        with self.assertRaises(FeastError):
            self.svc.diff_batches("missing_a", "missing_b")
