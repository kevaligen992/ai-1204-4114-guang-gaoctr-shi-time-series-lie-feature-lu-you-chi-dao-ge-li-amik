"""Dedicated unit tests for M3 (operator_version_router), covering TRAP-25 and TRAP-54."""

from __future__ import annotations

import tempfile
import unittest
from pathlib import Path

from realtime_ctr_feast.core import FeastWalDatabase, OperatorConflictError
from realtime_ctr_feast.operator_version_router import (
    OperatorVersionRouterService,
    OperatorVersionSpec,
)


def _spec(
    version_tag: str,
    eff_from: int,
    eff_to: int,
    lookback_ms: int = 1_800_000,
    recency_half_life_ms: int = 300_000,
    operator_name: str = "ctr_seq_v1",
) -> OperatorVersionSpec:
    return OperatorVersionSpec(
        operator_name=operator_name,
        version_tag=version_tag,
        effective_from_ms=eff_from,
        effective_to_ms=eff_to,
        lookback_ms=lookback_ms,
        max_seq_len=12,
        recency_half_life_ms=recency_half_life_ms,
        dwell_clip_z=4.0,
        prior_strength_m=20.0,
    )


class TestOperatorVersionRouter(unittest.TestCase):
    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        self.db = FeastWalDatabase(Path(self._tmp.name) / "m3.sqlite3")
        self.svc = OperatorVersionRouterService(self.db)

    def tearDown(self) -> None:
        self.db.close()
        self._tmp.cleanup()

    def test_overlapping_effective_window_rejected_trap25(self) -> None:
        """TRAP-25: Overlapping effective windows for the same operator raise OperatorConflictError."""
        self.svc.register_version(_spec("v1.0.0", 1_000_000, 2_000_000), activate=True)
        with self.assertRaises(OperatorConflictError):
            self.svc.register_version(_spec("v1.1.0", 1_999_999, 3_000_000))
        with self.assertRaises(OperatorConflictError):
            self.svc.register_version(_spec("v1.2.0", 1_200_000, 1_500_000))

    def test_adjacent_half_open_windows_allowed_trap25(self) -> None:
        """TRAP-25: Touching half-open windows [t0, t1) and [t1, t2) register cleanly without conflict."""
        s1 = self.svc.register_version(_spec("v1.0.0", 1_000_000, 2_000_000), activate=False)
        s2 = self.svc.register_version(_spec("v2.0.0", 2_000_000, 3_000_000), activate=False)
        self.assertEqual(s1.effective_to_ms, s2.effective_from_ms)

        r1 = self.svc.resolve_operator("ctr_seq_v1", request_ts_ms=1_999_999, prefer_active=False)
        r2 = self.svc.resolve_operator("ctr_seq_v1", request_ts_ms=2_000_000, prefer_active=False)
        self.assertEqual(r1.spec.version_tag, "v1.0.0")
        self.assertEqual(r2.spec.version_tag, "v2.0.0")

    def test_config_hash_cache_invalidation_on_version_switch_trap54(self) -> None:
        """TRAP-54: Activating a new version invalidates stale cache entries and changes config_hash."""
        self.svc.register_version(_spec("v1.0.0", 1_000_000, 2_000_000, recency_half_life_ms=300_000), activate=True)
        self.svc.register_version(_spec("v2.0.0", 2_000_000, 3_000_000, recency_half_life_ms=600_000), activate=False)

        first = self.svc.resolve_operator("ctr_seq_v1")
        second = self.svc.resolve_operator("ctr_seq_v1")
        self.assertFalse(first.cache_hit)
        self.assertTrue(second.cache_hit)
        self.assertEqual(first.spec.version_tag, "v1.0.0")

        self.svc.activate_version("ctr_seq_v1", "v2.0.0", activated_at_ms=2_000_000)
        after_switch = self.svc.resolve_operator("ctr_seq_v1")
        self.assertFalse(after_switch.cache_hit)
        self.assertEqual(after_switch.spec.version_tag, "v2.0.0")
        self.assertNotEqual(after_switch.spec.config_hash, first.spec.config_hash)
        self.assertNotAlmostEqual(after_switch.compiled_decay_lambda, first.compiled_decay_lambda)
        self.assertGreaterEqual(self.svc.cache_stats().invalidations, 1)

    def test_config_hash_invalidation_on_param_update_trap54(self) -> None:
        """TRAP-54: Updating parameters of an active version alters config_hash and busts cache."""
        v1_a = self.svc.register_version(_spec("v1.0.0", 1_000_000, 2_000_000, lookback_ms=900_000), activate=True)
        res_a = self.svc.resolve_operator("ctr_seq_v1")
        self.assertEqual(res_a.spec.lookback_ms, 900_000)

        v1_b = self.svc.register_version(_spec("v1.0.0", 1_000_000, 2_000_000, lookback_ms=1_500_000), activate=True)
        self.assertNotEqual(v1_a.config_hash, v1_b.config_hash)
        res_b = self.svc.resolve_operator("ctr_seq_v1")
        self.assertFalse(res_b.cache_hit)
        self.assertEqual(res_b.spec.lookback_ms, 1_500_000)

    def test_different_operators_may_share_time_windows(self) -> None:
        """Distinct operator names can hold identical effective intervals without conflict."""
        self.svc.register_version(_spec("v1", 1_000_000, 2_000_000, operator_name="op_a"), activate=True)
        self.svc.register_version(_spec("v1", 1_000_000, 2_000_000, operator_name="op_b"), activate=True)
        self.assertEqual(len(self.svc.list_versions()), 2)

    def test_activate_unknown_version_raises_conflict_error(self) -> None:
        """Activating a non-existent version raises OperatorConflictError."""
        with self.assertRaises(OperatorConflictError):
            self.svc.activate_version("ctr_seq_v1", "v9.9.9", activated_at_ms=1_000_000)
