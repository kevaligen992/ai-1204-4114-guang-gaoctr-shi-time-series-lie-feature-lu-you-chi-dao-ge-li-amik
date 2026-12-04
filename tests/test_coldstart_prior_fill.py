"""Dedicated unit tests for M5 (coldstart_prior_fill), covering TRAP-43 zero-click safe CTR."""

from __future__ import annotations

import math
import tempfile
import unittest
from pathlib import Path

from realtime_ctr_feast.coldstart_prior_fill import (
    ColdStartPriorFillService,
    FallbackTier,
    PriorHierarchyNode,
)
from realtime_ctr_feast.core import ColdStartPriorError, FeastWalDatabase
from realtime_ctr_feast.operator_version_router import OperatorVersionSpec
from realtime_ctr_feast.sequence_window_agg import (
    AdServeRequest,
    SequenceWindowFeatures,
    WelfordRunningStats,
)


def _op(prior_strength_m: float = 20.0) -> OperatorVersionSpec:
    return OperatorVersionSpec(
        operator_name="ctr_seq_v1",
        version_tag="v1.0.0",
        effective_from_ms=1_000_000,
        effective_to_ms=2_000_000,
        lookback_ms=600_000,
        max_seq_len=10,
        recency_half_life_ms=120_000,
        dwell_clip_z=4.0,
        prior_strength_m=prior_strength_m,
        config_hash="hash_m5",
    )


def _seq_feat(req: AdServeRequest, impr: int, clicks: int) -> SequenceWindowFeatures:
    return SequenceWindowFeatures(
        request_id=req.request_id,
        user_id=req.user_id,
        ad_id=req.ad_id,
        request_ts_ms=req.request_ts_ms,
        operator_version="v1.0.0",
        config_hash="hash_m5",
        seq_len=impr + clicks,
        impression_count=impr,
        click_count=clicks,
        same_ad_click_count=clicks,
        same_category_click_count=clicks,
        raw_ctr=(clicks / impr) if impr > 0 else None,
        recency_weighted_ctr=0.0,
        dwell_stats=WelfordRunningStats(0, 0.0, 0.0, 0.0),
        scaled_dwell_seq=(),
        recency_weight_seq=(),
        future_leak_blocked_count=0,
        quarantined_excluded_count=0,
    )


class TestColdStartPriorFill(unittest.TestCase):
    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        self.db = FeastWalDatabase(Path(self._tmp.name) / "m5.sqlite3")
        self.svc = ColdStartPriorFillService(
            self.db,
            global_prior_ctr=0.032,
            global_prior_strength=50.0,
            coldstart_min_impressions=15,
        )
        self.svc.upsert_priors(
            [
                PriorHierarchyNode("category", "cat_ecom", "global", "global", 10_000, 500, 100),
                PriorHierarchyNode("advertiser", "adv_warm", "category", "cat_ecom", 2_000, 140, 100),
                PriorHierarchyNode("advertiser", "adv_zero", "category", "cat_ecom", 30, 0, 100),
                PriorHierarchyNode("ad", "ad_hot", "campaign", "cmp_hot", 500, 45, 100),
            ]
        )

    def tearDown(self) -> None:
        self.db.close()
        self._tmp.cleanup()

    def test_zero_click_cold_advertiser_safe_fallback_trap43(self) -> None:
        """TRAP-43: Zero-click cold advertiser yields bounded finite Bayesian CTR and fallback flag."""
        req = AdServeRequest("r_zero", "u1", "ad_new", "cmp_new", "adv_zero", "cat_ecom", 1_500_000)
        res = self.svc.fill_coldstart_feature(req, _seq_feat(req, 0, 0), _op())
        self.assertTrue(res.used_fallback)
        self.assertTrue(res.zero_click_safe)
        self.assertEqual(res.fallback_tier, FallbackTier.ADVERTISER_PRIOR)
        self.assertTrue(math.isfinite(res.smoothed_ctr))
        self.assertGreater(res.smoothed_ctr, 0.0)
        self.assertLess(res.smoothed_ctr, 1.0)

    def test_empty_positive_calibration_slice_safe_trap43(self) -> None:
        """TRAP-43: All-zero click labels return calibration_ratio=None and finite logloss without ZeroDivisionError."""
        report = self.svc.evaluate_slice_calibration([0.03, 0.05, 0.02], [0, 0, 0])
        self.assertEqual(report.sample_count, 3)
        self.assertEqual(report.positive_count, 0)
        self.assertEqual(report.empirical_ctr, 0.0)
        self.assertIsNone(report.calibration_ratio)
        self.assertEqual(report.degraded_reason, "zero_positive_clicks_in_slice")
        self.assertIsNotNone(report.logloss)
        assert report.logloss is not None
        self.assertTrue(math.isfinite(report.logloss))

    def test_empty_evaluation_slice_safe_trap43(self) -> None:
        """TRAP-43: Empty evaluation slice degrades cleanly without raising ZeroDivisionError."""
        report = self.svc.evaluate_slice_calibration([], [])
        self.assertEqual(report.sample_count, 0)
        self.assertEqual(report.degraded_reason, "empty_evaluation_slice")
        self.assertIsNone(report.empirical_ctr)
        self.assertIsNone(report.logloss)

    def test_unknown_hierarchy_falls_back_to_global_prior(self) -> None:
        """Completely unseen category/advertiser/ad falls back to global_prior_ctr."""
        req = AdServeRequest("r_unk", "u1", "ad_x", "cmp_x", "adv_x", "cat_x", 1_500_000)
        res = self.svc.fill_coldstart_feature(req, _seq_feat(req, 0, 0), _op())
        self.assertEqual(res.fallback_tier, FallbackTier.GLOBAL_PRIOR)
        self.assertAlmostEqual(res.smoothed_ctr, 0.032, places=6)
        self.assertAlmostEqual(res.shrinkage_weight, 1.0, places=6)

    def test_hot_ad_uses_observed_tier_without_fallback(self) -> None:
        """Warm ad exceeding coldstart_min_impressions with clicks resolves to AD_OBSERVED."""
        req = AdServeRequest("r_hot", "u1", "ad_hot", "cmp_hot", "adv_warm", "cat_ecom", 1_500_000)
        res = self.svc.fill_coldstart_feature(req, _seq_feat(req, 10, 1), _op())
        self.assertFalse(res.used_fallback)
        self.assertEqual(res.fallback_tier, FallbackTier.AD_OBSERVED)
        self.assertGreater(res.smoothed_ctr, 0.07)

    def test_invalid_prior_counts_rejected(self) -> None:
        """Clicks exceeding impressions raises ColdStartPriorError."""
        with self.assertRaises(ColdStartPriorError):
            PriorHierarchyNode("ad", "bad", "campaign", "c", impressions=5, clicks=9)
