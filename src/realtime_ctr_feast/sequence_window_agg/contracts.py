"""Contracts for point-in-time ad sequence aggregation and Welford dwell scaling."""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any

from realtime_ctr_feast.core import FeastError


@dataclass(frozen=True)
class AdServeRequest:
    """Online CTR scoring request anchored at request_ts_ms."""

    request_id: str
    user_id: str
    ad_id: str
    campaign_id: str
    advertiser_id: str
    category_id: str
    request_ts_ms: int

    def __post_init__(self) -> None:
        if not self.request_id.strip():
            raise FeastError("request_id must be non-empty")
        if not self.user_id.strip() or not self.ad_id.strip():
            raise FeastError("user_id and ad_id must be non-empty")
        if self.request_ts_ms < 0:
            raise FeastError(f"request_ts_ms must be >= 0, got {self.request_ts_ms}")

    @classmethod
    def from_dict(cls, raw: dict[str, Any]) -> "AdServeRequest":
        return cls(
            request_id=str(raw["request_id"]),
            user_id=str(raw["user_id"]),
            ad_id=str(raw["ad_id"]),
            campaign_id=str(raw.get("campaign_id", "cmp_default")),
            advertiser_id=str(raw.get("advertiser_id", "adv_default")),
            category_id=str(raw.get("category_id", "cat_general")),
            request_ts_ms=int(raw["request_ts_ms"]),
        )

    def to_dict(self) -> dict[str, Any]:
        return {
            "request_id": self.request_id,
            "user_id": self.user_id,
            "ad_id": self.ad_id,
            "campaign_id": self.campaign_id,
            "advertiser_id": self.advertiser_id,
            "category_id": self.category_id,
            "request_ts_ms": self.request_ts_ms,
        }


@dataclass(frozen=True)
class WelfordRunningStats:
    """Numerically stable mean and variance computed via Welford's one-pass algorithm."""

    count: int
    mean: float
    variance: float
    std: float

    def to_dict(self) -> dict[str, Any]:
        return {
            "count": self.count,
            "mean": round(self.mean, 8),
            "variance": round(self.variance, 8),
            "std": round(self.std, 8),
        }


@dataclass(frozen=True)
class PointInTimeSequence:
    """Leak-free ordered behavioral event slice strictly preceding request_ts_ms."""

    request_id: str
    user_id: str
    request_ts_ms: int
    lookback_start_ms: int
    event_ids: tuple[str, ...] = field(default_factory=tuple)
    dwell_values_ms: tuple[float, ...] = field(default_factory=tuple)
    recency_weights: tuple[float, ...] = field(default_factory=tuple)
    click_indicators: tuple[int, ...] = field(default_factory=tuple)
    future_leak_blocked_count: int = 0
    quarantined_excluded_count: int = 0


@dataclass(frozen=True)
class SequenceWindowFeatures:
    """Aggregated online sequence features for a single CTR request."""

    request_id: str
    user_id: str
    ad_id: str
    request_ts_ms: int
    operator_version: str
    config_hash: str
    seq_len: int
    impression_count: int
    click_count: int
    same_ad_click_count: int
    same_category_click_count: int
    raw_ctr: float | None
    recency_weighted_ctr: float
    dwell_stats: WelfordRunningStats
    scaled_dwell_seq: tuple[float, ...]
    recency_weight_seq: tuple[float, ...]
    future_leak_blocked_count: int
    quarantined_excluded_count: int

    def to_dict(self) -> dict[str, Any]:
        return {
            "request_id": self.request_id,
            "user_id": self.user_id,
            "ad_id": self.ad_id,
            "request_ts_ms": self.request_ts_ms,
            "operator_version": self.operator_version,
            "config_hash": self.config_hash,
            "seq_len": self.seq_len,
            "impression_count": self.impression_count,
            "click_count": self.click_count,
            "same_ad_click_count": self.same_ad_click_count,
            "same_category_click_count": self.same_category_click_count,
            "raw_ctr": None if self.raw_ctr is None else round(self.raw_ctr, 8),
            "recency_weighted_ctr": round(self.recency_weighted_ctr, 8),
            "dwell_stats": self.dwell_stats.to_dict(),
            "scaled_dwell_seq": [round(x, 8) for x in self.scaled_dwell_seq],
            "recency_weight_seq": [round(x, 8) for x in self.recency_weight_seq],
            "future_leak_blocked_count": self.future_leak_blocked_count,
            "quarantined_excluded_count": self.quarantined_excluded_count,
        }
