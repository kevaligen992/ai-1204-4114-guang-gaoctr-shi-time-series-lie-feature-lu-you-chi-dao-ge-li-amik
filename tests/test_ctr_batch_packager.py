"""Dedicated unit tests for M6 (ctr_batch_packager), covering TRAP-53 batch-vs-single parity."""

from __future__ import annotations

import tempfile
import unittest
from pathlib import Path

from realtime_ctr_feast.coldstart_prior_fill import (
    ColdStartPriorFillService,
    PriorHierarchyNode,
)
from realtime_ctr_feast.core import BatchParityError, FeastWalDatabase
from realtime_ctr_feast.ctr_batch_packager import CtrBatchPackagerService
from realtime_ctr_feast.ctr_batch_packager.masked_batch_packer import (
    check_batch_vs_single_parity,
)
from realtime_ctr_feast.event_watermark_intake import (
    AdStreamEvent,
    EventKind,
    WatermarkIntakeService,
)
from realtime_ctr_feast.late_click_quarantine import LateClickQuarantineService
from realtime_ctr_feast.operator_version_router import (
    OperatorVersionRouterService,
    OperatorVersionSpec,
)
from realtime_ctr_feast.sequence_window_agg import (
    AdServeRequest,
    SequenceWindowAggService,
)


class TestCtrBatchPackager(unittest.TestCase):
    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        self.db = FeastWalDatabase(Path(self._tmp.name) / "m6.sqlite3")
        self.intake = WatermarkIntakeService(self.db)
        self.quarantine = LateClickQuarantineService(self.db)
        self.router = OperatorVersionRouterService(self.db)
        self.seq = SequenceWindowAggService(self.intake, self.quarantine)
        self.cold = ColdStartPriorFillService(self.db)
        self.svc = CtrBatchPackagerService(self.router, self.seq, self.cold)

        self.router.register_version(
            OperatorVersionSpec(
                operator_name="ctr_seq_v1",
                version_tag="v1.0.0",
                effective_from_ms=1_000_000,
                effective_to_ms=5_000_000,
                lookback_ms=600_000,
                max_seq_len=10,
                recency_half_life_ms=180_000,
                dwell_clip_z=4.0,
                prior_strength_m=20.0,
            ),
            activate=True,
        )
        self.cold.upsert_priors(
            [PriorHierarchyNode("category", "cat_ecom", "global", "global", 5000, 250, 100)]
        )
        # User u_long has 5 events, u_short has 1 event, u_empty has 0 events
        events = [
            AdStreamEvent(f"el_{i}", "feed_main", "u_long", "ad_1", "cmp_1", "adv_1", "cat_ecom",
                          EventKind.CLICK if i % 2 else EventKind.IMPRESSION,
                          1_500_000 + i * 20_000, 1_500_010 + i * 20_000, 1000.0 + i * 750.0, 15.0)
            for i in range(5)
        ] + [
            AdStreamEvent("es_0", "feed_main", "u_short", "ad_2", "cmp_2", "adv_2", "cat_ecom",
                          EventKind.IMPRESSION, 1_550_000, 1_550_010, 3200.0, 12.0)
        ]
        self.intake.ingest_events(events)

    def tearDown(self) -> None:
        self.db.close()
        self._tmp.cleanup()

    def test_batch_vs_single_exact_invariance_under_dynamic_padding_trap53(self) -> None:
        """TRAP-53: Padded batch rows match single-request rows within 1e-12 even with extreme pad values."""
        reqs = [
            AdServeRequest("r_long", "u_long", "ad_1", "cmp_1", "adv_1", "cat_ecom", 1_650_000),
            AdServeRequest("r_short", "u_short", "ad_2", "cmp_2", "adv_2", "cat_ecom", 1_650_000),
            AdServeRequest("r_empty", "u_empty", "ad_3", "cmp_3", "adv_3", "cat_ecom", 1_650_000),
        ]
        batched, parity = self.svc.verify_batch_single_parity(
            operator_name="ctr_seq_v1",
            requests=reqs,
            pad_value=-99999.0,
            tolerance=1e-12,
        )
        self.assertTrue(parity.passed)
        self.assertEqual(parity.checked_rows, 3)
        self.assertLessEqual(parity.max_abs_diff, 1e-12)
        self.assertIsNotNone(batched.padded_tensor)
        assert batched.padded_tensor is not None
        self.assertEqual(batched.padded_tensor.padded_seq_len, 5)
        self.assertEqual(batched.padded_tensor.validity_mask[0], (1, 1, 1, 1, 1))
        self.assertEqual(batched.padded_tensor.validity_mask[1], (1, 0, 0, 0, 0))
        self.assertEqual(batched.padded_tensor.validity_mask[2], (0, 0, 0, 0, 0))

    def test_pad_value_independence_trap53(self) -> None:
        """TRAP-53: Changing pad_value from 0.0 to +1e6 leaves all packaged CtrFeatureRows bit-identical."""
        reqs = [
            AdServeRequest("r1", "u_long", "ad_1", "cmp_1", "adv_1", "cat_ecom", 1_650_000),
            AdServeRequest("r2", "u_short", "ad_2", "cmp_2", "adv_2", "cat_ecom", 1_650_000),
        ]
        b_zero = self.svc.assemble_batch("ctr_seq_v1", reqs, batch_id="b0", pad_value=0.0)
        b_huge = self.svc.assemble_batch("ctr_seq_v1", reqs, batch_id="b1", pad_value=1_000_000.0)
        self.assertEqual(b_zero.batch_fingerprint, b_huge.batch_fingerprint)
        self.assertEqual(b_zero.rows, b_huge.rows)

    def test_batch_propagates_operator_version_switch(self) -> None:
        """Switching operator version updates batch operator_version, config_hash, and smoothed CTR."""
        req = [AdServeRequest("r1", "u_long", "ad_1", "cmp_1", "adv_1", "cat_ecom", 1_650_000)]
        b1 = self.svc.assemble_batch("ctr_seq_v1", req, batch_id="b_v1")

        self.router.register_version(
            OperatorVersionSpec(
                operator_name="ctr_seq_v1",
                version_tag="v2.0.0",
                effective_from_ms=5_000_000,
                effective_to_ms=9_000_000,
                lookback_ms=600_000,
                max_seq_len=10,
                recency_half_life_ms=600_000,
                dwell_clip_z=3.0,
                prior_strength_m=80.0,
            ),
            activate=True,
        )
        b2 = self.svc.assemble_batch("ctr_seq_v1", req, batch_id="b_v2")
        self.assertEqual(b1.operator_version, "v1.0.0")
        self.assertEqual(b2.operator_version, "v2.0.0")
        self.assertNotEqual(b1.config_hash, b2.config_hash)
        self.assertNotEqual(b1.rows[0].shrinkage_weight, b2.rows[0].shrinkage_weight)

    def test_empty_request_batch_handled_cleanly(self) -> None:
        """Assembling an empty request list returns an empty padded tensor and valid fingerprint."""
        batch = self.svc.assemble_batch("ctr_seq_v1", [], batch_id="empty_b")
        self.assertEqual(len(batch.rows), 0)
        assert batch.padded_tensor is not None
        self.assertEqual(batch.padded_tensor.batch_size, 0)
        self.assertTrue(len(batch.batch_fingerprint) == 24)

    def test_coldstart_fallback_count_tallied_in_batch(self) -> None:
        """Batch accurately aggregates coldstart_fallback_count across mixed requests."""
        reqs = [
            AdServeRequest("r_a", "u_short", "ad_2", "cmp_2", "adv_2", "cat_ecom", 1_650_000),
            AdServeRequest("r_b", "u_empty", "ad_3", "cmp_3", "adv_3", "cat_ecom", 1_650_000),
        ]
        batch = self.svc.assemble_batch("ctr_seq_v1", reqs)
        self.assertEqual(batch.coldstart_fallback_count, 2)

    def test_parity_checker_raises_on_injected_drift(self) -> None:
        """check_batch_vs_single_parity raises BatchParityError when numerical drift exceeds tolerance."""
        reqs = [AdServeRequest("r1", "u_long", "ad_1", "cmp_1", "adv_1", "cat_ecom", 1_650_000)]
        b = self.svc.assemble_batch("ctr_seq_v1", reqs)
        row = b.rows[0]
        from dataclasses import replace

        corrupted = replace(row, masked_dwell_mean=row.masked_dwell_mean + 0.05)
        with self.assertRaises(BatchParityError):
            check_batch_vs_single_parity([corrupted], [row], tolerance=1e-12, raise_on_failure=True)
