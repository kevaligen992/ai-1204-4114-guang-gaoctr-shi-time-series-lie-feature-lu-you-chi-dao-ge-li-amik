"""Tests for advertiser withdrawal recalculation scope adjudication (TRAP-61).

Covers the shared-prior recalculation ruling:
* scoped policy preserves shared ancestor priors so unrelated advertisers'
  cold-start results do not drift;
* nodes constituted solely by the withdrawn advertiser are retired and the
  hierarchy climbs past them;
* recompute policy subtracts the exact ledger slice and retires emptied nodes;
* post-withdrawal batches reject direct clicks / retired-only ancestor priors.
"""

from __future__ import annotations

import unittest

from realtime_ctr_feast.coldstart_prior_fill import (
    FallbackTier,
    PriorContribution,
    PriorHierarchyNode,
    WithdrawalScopePolicy,
    plan_advertiser_withdrawal,
)
from realtime_ctr_feast.coldstart_prior_fill.withdrawal_recalc import (
    assert_batch_free_of_withdrawn_advertiser,
)
from realtime_ctr_feast.core import WithdrawalError


def _nodes() -> list[PriorHierarchyNode]:
    return [
        # Shared category: two advertisers merged into one category prior.
        PriorHierarchyNode("category", "cat_shared", "global", "global", 1_000, 100, 1),
        # Category solely owned by the target advertiser (will be retired).
        PriorHierarchyNode("category", "cat_sole", "global", "global", 400, 40, 1),
        PriorHierarchyNode("advertiser", "adv_x", "category", "cat_shared", 600, 60, 1),
        PriorHierarchyNode("advertiser", "adv_y", "category", "cat_shared", 400, 40, 1),
        PriorHierarchyNode("advertiser", "adv_sole", "category", "cat_sole", 400, 40, 1),
        PriorHierarchyNode("campaign", "cmp_x1", "advertiser", "adv_x", 300, 30, 1),
        PriorHierarchyNode("ad", "ad_x1", "campaign", "cmp_x1", 100, 10, 1),
        PriorHierarchyNode("ad", "ad_y1", "campaign", "cmp_y1", 200, 20, 1),
    ]


def _contributions() -> list[PriorContribution]:
    return [
        PriorContribution("category", "cat_shared", "adv_x", 600, 60, 1),
        PriorContribution("category", "cat_shared", "adv_y", 400, 40, 1),
        PriorContribution("category", "cat_sole", "adv_sole", 400, 40, 1),
        PriorContribution("advertiser", "adv_x", "adv_x", 600, 60, 1),
        PriorContribution("advertiser", "adv_y", "adv_y", 400, 40, 1),
        PriorContribution("advertiser", "adv_sole", "adv_sole", 400, 40, 1),
        PriorContribution("campaign", "cmp_x1", "adv_x", 300, 30, 1),
        PriorContribution("ad", "ad_x1", "adv_x", 100, 10, 1),
        PriorContribution("ad", "ad_y1", "adv_y", 200, 20, 1),
    ]


class TestWithdrawalAdjudicationEngine(unittest.TestCase):
    def test_scoped_policy_preserves_shared_category_and_retire_sole_nodes(self) -> None:
        plan = plan_advertiser_withdrawal(
            advertiser_id="adv_x",
            hierarchy_nodes=_nodes(),
            contributions=_contributions(),
            scope_policy=WithdrawalScopePolicy.SCOPED,
        )
        actions = {(a.entity_level, a.entity_id): a.action for a in plan.affected_nodes}
        # Shared category prior stays verbatim: unrelated advertiser adv_y must not drift.
        shared = next(a for a in plan.affected_nodes if a.entity_id == "cat_shared")
        self.assertEqual(shared.action, "preserve")
        self.assertEqual(shared.after_impressions, 1_000)
        self.assertEqual(shared.after_clicks, 100)
        self.assertIn("category:cat_shared", plan.shared_preserved_node_keys)
        # Owned subtree is retired / recalculated.
        self.assertEqual(actions[("ad", "ad_x1")], "retire")
        self.assertEqual(actions[("campaign", "cmp_x1")], "retire")
        self.assertEqual(actions[("advertiser", "adv_x")], "retire")
        self.assertIn("ad:ad_x1", plan.retired_node_keys)
        self.assertIn("advertiser:adv_x", plan.retired_node_keys)
        # Unrelated advertiser's nodes never appear in the plan.
        self.assertNotIn(("ad", "ad_y1"), actions)
        self.assertNotIn(("advertiser", "adv_y"), actions)

    def test_scoped_policy_sole_category_retired_and_clicks_revoked(self) -> None:
        plan = plan_advertiser_withdrawal(
            advertiser_id="adv_sole",
            hierarchy_nodes=_nodes(),
            contributions=_contributions(),
            scope_policy=WithdrawalScopePolicy.SCOPED,
        )
        actions = {(a.entity_level, a.entity_id): a.action for a in plan.affected_nodes}
        self.assertEqual(actions[("category", "cat_sole")], "retire")
        self.assertIn("category:cat_sole", plan.retired_node_keys)
        # All revoked clicks came solely from adv_sole.
        self.assertEqual(plan.revoked_clicks, 40 + 40)
        self.assertEqual(plan.revoked_impressions, 400 + 400)

    def test_recompute_policy_subtracts_exact_slice_from_shared_prior(self) -> None:
        plan = plan_advertiser_withdrawal(
            advertiser_id="adv_x",
            hierarchy_nodes=_nodes(),
            contributions=_contributions(),
            scope_policy=WithdrawalScopePolicy.RECOMPUTE,
        )
        shared = next(a for a in plan.affected_nodes if a.entity_id == "cat_shared")
        self.assertEqual(shared.action, "recalculate")
        # 1000 - 600 = 400 impressions; 100 - 60 = 40 clicks remain (adv_y's slice).
        self.assertEqual(shared.after_impressions, 400)
        self.assertEqual(shared.after_clicks, 40)
        self.assertEqual(shared.sole_contributor, False)
        # Recomputed node still counts as a touched shared node, not retired.
        self.assertIn("category:cat_shared", plan.shared_preserved_node_keys)
        self.assertNotIn("category:cat_shared", plan.retired_node_keys)

    def test_recompute_policy_retires_node_drained_to_zero(self) -> None:
        plan = plan_advertiser_withdrawal(
            advertiser_id="adv_sole",
            hierarchy_nodes=_nodes(),
            contributions=_contributions(),
            scope_policy=WithdrawalScopePolicy.RECOMPUTE,
        )
        sole = next(a for a in plan.affected_nodes if a.entity_id == "cat_sole")
        self.assertEqual(sole.action, "retire")
        self.assertEqual(sole.after_impressions, 0)
        self.assertIn("category:cat_sole", plan.retired_node_keys)

    def test_unknown_advertiser_rejected(self) -> None:
        with self.assertRaises(WithdrawalError):
            plan_advertiser_withdrawal(
                advertiser_id="adv_ghost",
                hierarchy_nodes=_nodes(),
                contributions=_contributions(),
            )

    def test_batch_contamination_guard_blocks_direct_and_retired_prior(self) -> None:
        hierarchy = {
            ("ad", "ad_x1"): PriorHierarchyNode(
                "ad", "ad_x1", "campaign", "cmp_x1", 0, 0, retired=True
            ),
            ("category", "cat_sole"): PriorHierarchyNode(
                "category", "cat_sole", "global", "global", 400, 40, retired=True
            ),
        }
        clean_rows = [
            {
                "request_id": "r1",
                "ad_id": "ad_y1",
                "advertiser_id": "adv_y",
                "campaign_id": "cmp_y1",
                "category_id": "cat_shared",
                "fallback_tier": FallbackTier.CATEGORY_PRIOR.value,
            }
        ]
        # Clean batch passes.
        assert_batch_free_of_withdrawn_advertiser("adv_x", clean_rows, hierarchy)

        dirty_direct = [
            {
                "request_id": "r2",
                "ad_id": "ad_new",
                "advertiser_id": "adv_x",
                "campaign_id": "cmp_new",
                "category_id": "cat_sole",
                "fallback_tier": FallbackTier.CATEGORY_PRIOR.value,
            }
        ]
        with self.assertRaises(WithdrawalError):
            assert_batch_free_of_withdrawn_advertiser("adv_x", dirty_direct, hierarchy)

        dirty_retired = [
            {
                "request_id": "r3",
                "ad_id": "ad_z",
                "advertiser_id": "adv_z",
                "campaign_id": "cmp_z",
                "category_id": "cat_sole",
                "fallback_tier": FallbackTier.CATEGORY_PRIOR.value,
            }
        ]
        with self.assertRaises(WithdrawalError):
            assert_batch_free_of_withdrawn_advertiser("adv_sole", dirty_retired, hierarchy)


if __name__ == "__main__":
    unittest.main()
