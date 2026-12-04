"""Module M5: Hierarchical advertiser/category Bayesian prior fallback with zero-click safe CTR."""

from realtime_ctr_feast.coldstart_prior_fill.contracts import (
    ColdStartFallbackResult,
    CtrCalibrationReport,
    FallbackTier,
    PriorContribution,
    PriorHierarchyNode,
    WithdrawalAffectedNode,
    WithdrawalRecord,
    WithdrawalScopePolicy,
    WithdrawalStatus,
)
from realtime_ctr_feast.coldstart_prior_fill.service import ColdStartPriorFillService
from realtime_ctr_feast.coldstart_prior_fill.withdrawal_recalc import (
    WithdrawalPlan,
    assert_batch_free_of_withdrawn_advertiser,
    plan_advertiser_withdrawal,
)

__all__ = [
    "ColdStartFallbackResult",
    "ColdStartPriorFillService",
    "CtrCalibrationReport",
    "FallbackTier",
    "PriorContribution",
    "PriorHierarchyNode",
    "WithdrawalAffectedNode",
    "WithdrawalPlan",
    "WithdrawalRecord",
    "WithdrawalScopePolicy",
    "WithdrawalStatus",
    "assert_batch_free_of_withdrawn_advertiser",
    "plan_advertiser_withdrawal",
]
