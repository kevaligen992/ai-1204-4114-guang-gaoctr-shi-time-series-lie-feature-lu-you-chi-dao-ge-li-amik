"""Integration tests for withdrawal recalculation, atomic batch publication, and audit immutability."""

from __future__ import annotations

import tempfile
import unittest
from pathlib import Path

from realtime_ctr_feast.api import FeastRuntime, dispatch_feast
from realtime_ctr_feast.coldstart_prior_fill import (
    FallbackTier,
    PriorContribution,
    PriorHierarchyNode,
    WithdrawalScopePolicy,
    WithdrawalStatus,
)
from realtime_ctr_feast.core import BatchPublishError, WithdrawalError
from realtime_ctr_feast.ctr_batch_packager import WithdrawalBatchCoordinator
from realtime_ctr_feast.operator_version_router import OperatorVersionSpec
from realtime_ctr_feast.sequence_window_agg import (
    AdServeRequest,
    SequenceWindowFeatures,
    WelfordRunningStats,
)


def _zero_seq_feat(req: AdServeRequest) -> SequenceWindowFeatures:
    return SequenceWindowFeatures(
        request_id=req.request_id,
        user_id=req.user_id,
        ad_id=req.ad_id,
        request_ts_ms=req.request_ts_ms,
        operator_version="v1.0.0",
        config_hash="hash_wd",
        seq_len=0,
        impression_count=0,
        click_count=0,
        same_ad_click_count=0,
        same_category_click_count=0,
        raw_ctr=None,
        recency_weighted_ctr=0.0,
        dwell_stats=WelfordRunningStats(0, 0.0, 0.0, 0.0),
        scaled_dwell_seq=(),
        recency_weight_seq=(),
        future_leak_blocked_count=0,
        quarantined_excluded_count=0,
    )


def _op() -> OperatorVersionSpec:
    return OperatorVersionSpec(
        operator_name="ctr_seq_v1",
        version_tag="v1.0.0",
        effective_from_ms=1_000_000,
        effective_to_ms=9_000_000,
        lookback_ms=600_000,
        max_seq_len=10,
        recency_half_life_ms=120_000,
        dwell_clip_z=4.0,
        prior_strength_m=20.0,
        config_hash="hash_wd",
    )


def _seed_priors(runtime: FeastRuntime) -> None:
    runtime.coldstart.upsert_priors(
        [
            # Shared category merging adv_x and adv_y clicks.
            PriorHierarchyNode("category", "cat_shared", "global", "global", 1_000, 100, 100),
            # Category solely constituted by adv_x.
            PriorHierarchyNode("category", "cat_sole", "global", "global", 400, 40, 100),
            PriorHierarchyNode("advertiser", "adv_x", "category", "cat_sole", 400, 40, 100),
            PriorHierarchyNode("advertiser", "adv_y", "category", "cat_shared", 400, 40, 100),
            PriorHierarchyNode("campaign", "cmp_x", "advertiser", "adv_x", 300, 30, 100),
            PriorHierarchyNode("ad", "ad_x", "campaign", "cmp_x", 100, 10, 100),
        ]
    )
    runtime.coldstart.upsert_contributions(
        [
            PriorContribution("category", "cat_shared", "adv_x", 600, 60, 100),
            PriorContribution("category", "cat_shared", "adv_y", 400, 40, 100),
            PriorContribution("category", "cat_sole", "adv_x", 400, 40, 100),
            PriorContribution("advertiser", "adv_x", "adv_x", 400, 40, 100),
            PriorContribution("advertiser", "adv_y", "adv_y", 400, 40, 100),
            PriorContribution("campaign", "cmp_x", "adv_x", 300, 30, 100),
            PriorContribution("ad", "ad_x", "adv_x", 100, 10, 100),
        ]
    )


class TestWithdrawalServiceAndCoordinator(unittest.TestCase):
    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        self.tmp_path = Path(self._tmp.name)
        self.runtime = FeastRuntime(
            db_path=self.tmp_path / "withdrawal.sqlite3",
            bootstrap_default_operator=False,
        )
        self.runtime.router.register_version(_op(), activate=True)
        _seed_priors(self.runtime)
        self.coordinator: WithdrawalBatchCoordinator = self.runtime.coordinator

    def tearDown(self) -> None:
        self.runtime.close()
        self._tmp.cleanup()

    def _request(self, req_id: str, advertiser_id: str, category_id: str) -> AdServeRequest:
        return AdServeRequest(
            request_id=req_id,
            user_id=f"u_{req_id}",
            ad_id=f"ad_{req_id}",
            campaign_id=f"cmp_{req_id}",
            advertiser_id=advertiser_id,
            category_id=category_id,
            request_ts_ms=1_500_000,
        )

    def test_two_phase_pending_blocks_publication_until_completed(self) -> None:
        staged = self.runtime.coldstart.begin_withdrawal(
            "adv_x", withdrawal_id="wd_pending"
        )
        self.assertEqual(staged.status, WithdrawalStatus.PENDING)
        self.assertTrue(self.runtime.coldstart.has_pending_withdrawal())

        reqs = [self._request("r1", "adv_y", "cat_shared")]
        batch = self.runtime.packager.assemble_batch("ctr_seq_v1", reqs)
        with self.assertRaises(BatchPublishError):
            self.coordinator.publish_batch(batch, reqs)

        completed = self.runtime.coldstart.complete_withdrawal("wd_pending")
        self.assertEqual(completed.status, WithdrawalStatus.COMPLETED)
        self.assertFalse(self.runtime.coldstart.has_pending_withdrawal())
        # After completion the clean batch can be published.
        receipt = self.coordinator.publish_batch(batch, reqs)
        self.assertEqual(receipt.status, "published")

    def test_rollback_leaves_priors_untouched_and_unblocks_publication(self) -> None:
        before = {
            (n.entity_level, n.entity_id): n
            for n in self.runtime.coldstart.list_priors()
        }
        self.runtime.coldstart.begin_withdrawal("adv_x", withdrawal_id="wd_rb")
        rolled = self.runtime.coldstart.rollback_withdrawal("wd_rb")
        self.assertEqual(rolled.status, WithdrawalStatus.ROLLED_BACK)
        after = {
            (n.entity_level, n.entity_id): n
            for n in self.runtime.coldstart.list_priors()
        }
        for key, node_before in before.items():
            self.assertEqual(node_before.impressions, after[key].impressions)
            self.assertEqual(node_before.clicks, after[key].clicks)
            self.assertEqual(node_before.retired, after[key].retired)
        self.assertFalse(self.runtime.coldstart.has_pending_withdrawal())

    def test_scoped_withdrawal_retire_sole_nodes_keeps_shared_prior(self) -> None:
        record = self.runtime.coldstart.withdraw_advertiser(
            "adv_x",
            scope_policy=WithdrawalScopePolicy.SCOPED,
            withdrawal_id="wd_scoped",
        )
        priors = {
            (n.entity_level, n.entity_id): n
            for n in self.runtime.coldstart.list_priors()
        }
        # Sole-constituted nodes retired.
        self.assertTrue(priors[("category", "cat_sole")].retired)
        self.assertTrue(priors[("advertiser", "adv_x")].retired)
        self.assertTrue(priors[("ad", "ad_x")].retired)
        # Shared category preserved with original counts -> adv_y cold-start does not drift.
        shared = priors[("category", "cat_shared")]
        self.assertFalse(shared.retired)
        self.assertEqual((shared.impressions, shared.clicks), (1_000, 100))
        self.assertIn("category:cat_shared", record.shared_preserved_node_keys)
        # Withdrawn advertiser's ledger removed.
        self.assertEqual(
            self.runtime.coldstart.list_contributions(advertiser_id="adv_x"), []
        )

    def test_recompute_withdrawal_subtracts_slice_from_shared_prior(self) -> None:
        self.runtime.coldstart.withdraw_advertiser(
            "adv_x",
            scope_policy=WithdrawalScopePolicy.RECOMPUTE,
            withdrawal_id="wd_recompute",
        )
        shared = next(
            n
            for n in self.runtime.coldstart.list_priors()
            if n.entity_level == "category" and n.entity_id == "cat_shared"
        )
        # adv_y's exact slice remains: 1000-600=400 impr, 100-60=40 clicks.
        self.assertFalse(shared.retired)
        self.assertEqual((shared.impressions, shared.clicks), (400, 40))

    def test_coldstart_climbs_past_retired_sole_category_to_global(self) -> None:
        # A new ad under the sole advertiser/category before withdrawal uses the
        # warm category prior; after withdrawal the retired path climbs to global.
        req = self._request("cold", "adv_x", "cat_sole")
        seq = _zero_seq_feat(req)
        before = self.runtime.coldstart.fill_coldstart_feature(req, seq, _op())
        # Before withdrawal the warm advertiser/category chain supplies the prior.
        self.assertIn(
            before.fallback_tier,
            (FallbackTier.ADVERTISER_PRIOR, FallbackTier.CATEGORY_PRIOR),
        )

        self.runtime.coldstart.withdraw_advertiser(
            "adv_x", withdrawal_id="wd_cold"
        )
        after = self.runtime.coldstart.fill_coldstart_feature(req, seq, _op())
        self.assertEqual(after.fallback_tier, FallbackTier.GLOBAL_PRIOR)
        self.assertNotEqual(before.smoothed_ctr, after.smoothed_ctr)

    def test_unrelated_advertiser_coldstart_unchanged_under_scoped_policy(self) -> None:
        req_y = self._request("cold_y", "adv_y", "cat_shared")
        seq = _zero_seq_feat(req_y)
        before = self.runtime.coldstart.fill_coldstart_feature(req_y, seq, _op())
        self.runtime.coldstart.withdraw_advertiser(
            "adv_x", withdrawal_id="wd_iso"
        )
        after = self.runtime.coldstart.fill_coldstart_feature(req_y, seq, _op())
        # Shared prior preserved: unrelated advertiser's estimate is bit-identical.
        self.assertEqual(before.smoothed_ctr, after.smoothed_ctr)
        self.assertEqual(before.fallback_tier, after.fallback_tier)

    def test_joint_withdraw_and_publish_is_atomic_and_blocks_contaminated_batch(self) -> None:
        clean_reqs = [self._request("clean", "adv_y", "cat_shared")]
        clean_batch = self.runtime.packager.assemble_batch(
            "ctr_seq_v1", clean_reqs, batch_id="batch_clean"
        )
        receipt = self.coordinator.withdraw_then_publish(
            advertiser_id="adv_x",
            batch=clean_batch,
            requests=clean_reqs,
            withdrawal_id="wd_joint_ok",
        )
        self.assertEqual(receipt.status, "published")
        self.assertEqual(receipt.withdrawal.status, WithdrawalStatus.COMPLETED)
        # A publication row and lineage commit both exist.
        publications = self.coordinator.list_publications()
        self.assertTrue(any(p["batch_id"] == "batch_clean" for p in publications))
        self.assertIsNotNone(
            self.runtime.lineage.get_commit_by_batch_id("batch_clean")
        )

        # A contaminated batch referencing the withdrawn advertiser must fail and
        # leave no lineage/publication trace behind.
        dirty_reqs = [self._request("dirty", "adv_x", "cat_sole")]
        dirty_batch = self.runtime.packager.assemble_batch(
            "ctr_seq_v1", dirty_reqs, batch_id="batch_dirty"
        )
        with self.assertRaises(WithdrawalError):
            self.coordinator.withdraw_then_publish(
                advertiser_id="adv_y",
                batch=dirty_batch,
                requests=dirty_reqs,
                withdrawal_id="wd_joint_dirty",
            )
        self.assertIsNone(
            self.runtime.lineage.get_commit_by_batch_id("batch_dirty")
        )
        self.assertFalse(
            any(p["batch_id"] == "batch_dirty" for p in self.coordinator.list_publications())
        )
        # The failed joint withdrawal ends rolled back, never stuck pending.
        failed = self.runtime.coldstart.get_withdrawal("wd_joint_dirty")
        self.assertEqual(failed.status, WithdrawalStatus.ROLLED_BACK)

    def test_published_batch_remains_reproducible_and_chain_unchanged(self) -> None:
        # Publish a batch before withdrawal; its lineage commit is immutable after.
        reqs = [self._request("pre", "adv_y", "cat_shared")]
        pre_batch = self.runtime.packager.assemble_batch(
            "ctr_seq_v1", reqs, batch_id="batch_pre"
        )
        pre_receipt = self.coordinator.publish_batch(pre_batch, reqs)
        pre_commit = self.runtime.lineage.get_commit_by_batch_id("batch_pre")
        pre_hash = pre_commit.lineage_hash
        pre_fingerprint = pre_commit.batch_fingerprint

        self.runtime.coldstart.withdraw_advertiser(
            "adv_x", withdrawal_id="wd_audit"
        )
        # Re-assemble the identical pre-withdrawal request set: the lineage row
        # itself is untouched and the hash chain still verifies.
        post_commit = self.runtime.lineage.get_commit_by_batch_id("batch_pre")
        self.assertEqual(post_commit.lineage_hash, pre_hash)
        self.assertEqual(post_commit.batch_fingerprint, pre_fingerprint)
        verification = self.runtime.lineage.verify_audit_chain()
        self.assertTrue(verification.chain_valid)
        self.assertEqual(pre_receipt.lineage_hash, pre_hash)


class TestWithdrawalApiDispatch(unittest.TestCase):
    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        self.tmp_path = Path(self._tmp.name)
        self.runtime = FeastRuntime(
            db_path=self.tmp_path / "api_withdrawal.sqlite3",
            bootstrap_default_operator=False,
        )
        self.runtime.router.register_version(_op(), activate=True)
        _seed_priors(self.runtime)

    def tearDown(self) -> None:
        self.runtime.close()
        self._tmp.cleanup()

    def test_full_withdrawal_api_workflow_and_pending_block(self) -> None:
        # Begin withdrawal via API.
        st, begin = dispatch_feast(
            self.runtime,
            "POST",
            "/api/withdrawals/begin",
            {"advertiser_id": "adv_x", "withdrawal_id": "wd_api"},
        )
        self.assertEqual(st, 200)
        self.assertEqual(begin["withdrawal"]["status"], "pending")

        # Publication while pending returns 409.
        reqs = [
            {
                "request_id": "r1",
                "user_id": "u1",
                "ad_id": "ad_new_y",
                "campaign_id": "cmp_y",
                "advertiser_id": "adv_y",
                "category_id": "cat_shared",
                "request_ts_ms": 1_500_000,
            }
        ]
        st, blocked = dispatch_feast(
            self.runtime,
            "POST",
            "/api/batches/publish",
            {"operator_name": "ctr_seq_v1", "requests": reqs, "batch_id": "b_blocked"},
        )
        self.assertEqual(st, 409)
        self.assertEqual(blocked["error_type"], "BatchPublishError")

        # Complete withdrawal.
        st, done = dispatch_feast(
            self.runtime,
            "POST",
            "/api/withdrawals/complete",
            {"withdrawal_id": "wd_api"},
        )
        self.assertEqual(st, 200)
        self.assertEqual(done["withdrawal"]["status"], "completed")
        self.assertIn("category:cat_sole", done["withdrawal"]["retired_node_keys"])

        # Now publication succeeds.
        st, published = dispatch_feast(
            self.runtime,
            "POST",
            "/api/batches/publish",
            {"operator_name": "ctr_seq_v1", "requests": reqs, "batch_id": "b_ok"},
        )
        self.assertEqual(st, 200)
        self.assertEqual(published["publication"]["status"], "published")

        # Withdrawal listing reflects state.
        st, listing = dispatch_feast(self.runtime, "GET", "/api/withdrawals")
        self.assertEqual(st, 200)
        self.assertEqual(len(listing["withdrawals"]), 1)
        self.assertIn("adv_x", listing["withdrawn_advertiser_ids"])
        self.assertEqual(listing["pending_withdrawal_ids"], [])

        # Lineage chain stays valid.
        st, lineage = dispatch_feast(self.runtime, "GET", "/api/lineage")
        self.assertEqual(st, 200)
        self.assertTrue(lineage["audit_verification"]["chain_valid"])

    def test_joint_publish_api_atomic_withdrawal(self) -> None:
        reqs = [
            {
                "request_id": "r2",
                "user_id": "u2",
                "ad_id": "ad_new_y2",
                "campaign_id": "cmp_y2",
                "advertiser_id": "adv_y",
                "category_id": "cat_shared",
                "request_ts_ms": 1_500_000,
            }
        ]
        st, resp = dispatch_feast(
            self.runtime,
            "POST",
            "/api/batches/publish",
            {
                "operator_name": "ctr_seq_v1",
                "requests": reqs,
                "batch_id": "b_joint",
                "withdraw_advertiser": {
                    "advertiser_id": "adv_x",
                    "scope_policy": "recompute",
                    "withdrawal_id": "wd_joint_api",
                },
            },
        )
        self.assertEqual(st, 200)
        self.assertEqual(resp["publication"]["withdrawal"]["status"], "completed")
        shared = next(
            n
            for n in self.runtime.coldstart.list_priors()
            if n.entity_level == "category" and n.entity_id == "cat_shared"
        )
        self.assertEqual((shared.impressions, shared.clicks), (400, 40))


if __name__ == "__main__":
    unittest.main()
