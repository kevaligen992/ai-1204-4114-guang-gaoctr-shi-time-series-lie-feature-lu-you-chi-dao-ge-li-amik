"""Contracts for hierarchical Bayesian cold-start CTR prior fallback and safe evaluation."""

from __future__ import annotations

from dataclasses import dataclass
from enum import Enum
from typing import Any

from realtime_ctr_feast.core import ColdStartPriorError


class FallbackTier(str, Enum):
    """Hierarchy level that supplied the CTR estimate or prior shrinkage anchor."""

    AD_OBSERVED = "ad_observed"
    CAMPAIGN_PRIOR = "campaign_prior"
    ADVERTISER_PRIOR = "advertiser_prior"
    CATEGORY_PRIOR = "category_prior"
    GLOBAL_PRIOR = "global_prior"


class WithdrawalScopePolicy(str, Enum):
    """Adjudication policy for shared ancestor priors when an advertiser is withdrawn."""

    SCOPED = "scoped"
    RECOMPUTE = "recompute"


class WithdrawalStatus(str, Enum):
    """Lifecycle state of an advertiser withdrawal recalculation request."""

    PENDING = "pending"
    COMPLETED = "completed"
    ROLLED_BACK = "rolled_back"


@dataclass(frozen=True)
class PriorContribution:
    """Per-advertiser contribution slice backing an aggregated hierarchical prior node."""

    entity_level: str
    entity_id: str
    advertiser_id: str
    impressions: int
    clicks: int
    updated_ts_ms: int = 0

    def __post_init__(self) -> None:
        if self.impressions < 0 or self.clicks < 0:
            raise ColdStartPriorError(
                f"contribution impressions/clicks must be non-negative, got "
                f"({self.impressions}, {self.clicks})"
            )
        if self.clicks > self.impressions and self.impressions > 0:
            raise ColdStartPriorError(
                f"contribution clicks ({self.clicks}) cannot exceed impressions "
                f"({self.impressions})"
            )

    @classmethod
    def from_dict(cls, raw: dict[str, Any]) -> "PriorContribution":
        return cls(
            entity_level=str(raw["entity_level"]).strip().lower(),
            entity_id=str(raw["entity_id"]),
            advertiser_id=str(raw["advertiser_id"]),
            impressions=int(raw.get("impressions", 0)),
            clicks=int(raw.get("clicks", 0)),
            updated_ts_ms=int(raw.get("updated_ts_ms", 0)),
        )

    def to_dict(self) -> dict[str, Any]:
        return {
            "entity_level": self.entity_level,
            "entity_id": self.entity_id,
            "advertiser_id": self.advertiser_id,
            "impressions": self.impressions,
            "clicks": self.clicks,
            "updated_ts_ms": self.updated_ts_ms,
        }


@dataclass(frozen=True)
class PriorHierarchyNode:
    """Aggregated impression/click prior statistics for an entity node in the ad hierarchy."""

    entity_level: str
    entity_id: str
    parent_level: str
    parent_id: str
    impressions: int
    clicks: int
    updated_ts_ms: int = 0
    retired: bool = False

    def __post_init__(self) -> None:
        valid_levels = {"ad", "campaign", "advertiser", "category", "global"}
        if self.entity_level not in valid_levels:
            raise ColdStartPriorError(f"Unsupported entity_level: {self.entity_level}")
        if self.impressions < 0 or self.clicks < 0:
            raise ColdStartPriorError(
                f"impressions and clicks must be non-negative, got ({self.impressions}, {self.clicks})"
            )
        if self.clicks > self.impressions and self.impressions > 0:
            raise ColdStartPriorError(
                f"clicks ({self.clicks}) cannot exceed impressions ({self.impressions})"
            )

    @classmethod
    def from_dict(cls, raw: dict[str, Any]) -> "PriorHierarchyNode":
        return cls(
            entity_level=str(raw["entity_level"]).strip().lower(),
            entity_id=str(raw["entity_id"]),
            parent_level=str(raw.get("parent_level", "global")).strip().lower(),
            parent_id=str(raw.get("parent_id", "global")),
            impressions=int(raw.get("impressions", 0)),
            clicks=int(raw.get("clicks", 0)),
            updated_ts_ms=int(raw.get("updated_ts_ms", 0)),
            retired=bool(raw.get("retired", False)),
        )

    def to_dict(self) -> dict[str, Any]:
        return {
            "entity_level": self.entity_level,
            "entity_id": self.entity_id,
            "parent_level": self.parent_level,
            "parent_id": self.parent_id,
            "impressions": self.impressions,
            "clicks": self.clicks,
            "updated_ts_ms": self.updated_ts_ms,
            "retired": self.retired,
        }


@dataclass(frozen=True)
class WithdrawalAffectedNode:
    """Recalculation decision recorded for a single hierarchy node touched by a withdrawal."""

    entity_level: str
    entity_id: str
    action: str
    policy: str
    before_impressions: int
    before_clicks: int
    after_impressions: int
    after_clicks: int
    sole_contributor: bool

    def to_dict(self) -> dict[str, Any]:
        return {
            "entity_level": self.entity_level,
            "entity_id": self.entity_id,
            "action": self.action,
            "policy": self.policy,
            "before_impressions": self.before_impressions,
            "before_clicks": self.before_clicks,
            "after_impressions": self.after_impressions,
            "after_clicks": self.after_clicks,
            "sole_contributor": self.sole_contributor,
        }


@dataclass(frozen=True)
class WithdrawalRecord:
    """Audit record describing one advertiser withdrawal recalculation and its scope adjudication."""

    withdrawal_id: str
    advertiser_id: str
    scope_policy: WithdrawalScopePolicy
    status: WithdrawalStatus
    affected_nodes: tuple[WithdrawalAffectedNode, ...]
    retired_node_keys: tuple[str, ...]
    shared_preserved_node_keys: tuple[str, ...]
    revoked_impressions: int
    revoked_clicks: int
    requested_at_ms: int
    completed_at_ms: int = 0

    def to_dict(self) -> dict[str, Any]:
        return {
            "withdrawal_id": self.withdrawal_id,
            "advertiser_id": self.advertiser_id,
            "scope_policy": self.scope_policy.value,
            "status": self.status.value,
            "affected_nodes": [n.to_dict() for n in self.affected_nodes],
            "retired_node_keys": list(self.retired_node_keys),
            "shared_preserved_node_keys": list(self.shared_preserved_node_keys),
            "revoked_impressions": self.revoked_impressions,
            "revoked_clicks": self.revoked_clicks,
            "requested_at_ms": self.requested_at_ms,
            "completed_at_ms": self.completed_at_ms,
        }


@dataclass(frozen=True)
class ColdStartFallbackResult:
    """Smoothed CTR estimate and fallback metadata for an ad request."""

    request_id: str
    ad_id: str
    observed_impressions: int
    observed_clicks: int
    smoothed_ctr: float
    prior_ctr: float
    prior_strength: float
    shrinkage_weight: float
    fallback_tier: FallbackTier
    used_fallback: bool
    zero_click_safe: bool

    def to_dict(self) -> dict[str, Any]:
        return {
            "request_id": self.request_id,
            "ad_id": self.ad_id,
            "observed_impressions": self.observed_impressions,
            "observed_clicks": self.observed_clicks,
            "smoothed_ctr": round(self.smoothed_ctr, 8),
            "prior_ctr": round(self.prior_ctr, 8),
            "prior_strength": round(self.prior_strength, 4),
            "shrinkage_weight": round(self.shrinkage_weight, 6),
            "fallback_tier": self.fallback_tier.value,
            "used_fallback": self.used_fallback,
            "zero_click_safe": self.zero_click_safe,
        }


@dataclass(frozen=True)
class CtrCalibrationReport:
    """Safe offline/online CTR evaluation summary resilient to empty-positive slices (TRAP-43)."""

    sample_count: int
    positive_count: int
    predicted_mean_ctr: float
    empirical_ctr: float | None
    calibration_ratio: float | None
    logloss: float | None
    degraded_reason: str | None = None

    def to_dict(self) -> dict[str, Any]:
        return {
            "sample_count": self.sample_count,
            "positive_count": self.positive_count,
            "predicted_mean_ctr": round(self.predicted_mean_ctr, 8),
            "empirical_ctr": None
            if self.empirical_ctr is None
            else round(self.empirical_ctr, 8),
            "calibration_ratio": None
            if self.calibration_ratio is None
            else round(self.calibration_ratio, 6),
            "logloss": None if self.logloss is None else round(self.logloss, 8),
            "degraded_reason": self.degraded_reason,
        }
