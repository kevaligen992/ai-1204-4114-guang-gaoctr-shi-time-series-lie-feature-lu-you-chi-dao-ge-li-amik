"""Contracts for padded CTR feature batches, validity masks, and batch-vs-single parity."""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any


@dataclass(frozen=True)
class PaddedSequenceTensor:
    """Dynamically padded sequence matrix with explicit 1/0 validity mask."""

    batch_size: int
    padded_seq_len: int
    dwell_matrix: tuple[tuple[float, ...], ...]
    recency_weight_matrix: tuple[tuple[float, ...], ...]
    validity_mask: tuple[tuple[int, ...], ...]

    def to_dict(self) -> dict[str, Any]:
        return {
            "batch_size": self.batch_size,
            "padded_seq_len": self.padded_seq_len,
            "dwell_matrix": [
                [round(val, 8) for val in row] for row in self.dwell_matrix
            ],
            "recency_weight_matrix": [
                [round(val, 8) for val in row] for row in self.recency_weight_matrix
            ],
            "validity_mask": [list(row) for row in self.validity_mask],
        }


@dataclass(frozen=True)
class CtrFeatureRow:
    """Single packaged CTR serving feature vector combining sequence stats and cold-start fallback."""

    request_id: str
    user_id: str
    ad_id: str
    request_ts_ms: int
    operator_version: str
    config_hash: str
    seq_len: int
    masked_dwell_mean: float
    masked_dwell_l2: float
    masked_recency_weighted_dwell: float
    recency_weighted_ctr: float
    smoothed_ctr: float
    prior_ctr: float
    shrinkage_weight: float
    fallback_tier: str
    used_fallback: bool
    future_leak_blocked_count: int
    quarantined_excluded_count: int

    def numeric_vector(self) -> tuple[float, ...]:
        """Deterministic dense feature vector used for model scoring and parity verification."""
        return (
            float(self.seq_len),
            self.masked_dwell_mean,
            self.masked_dwell_l2,
            self.masked_recency_weighted_dwell,
            self.recency_weighted_ctr,
            self.smoothed_ctr,
            self.prior_ctr,
            self.shrinkage_weight,
        )

    def to_dict(self) -> dict[str, Any]:
        return {
            "request_id": self.request_id,
            "user_id": self.user_id,
            "ad_id": self.ad_id,
            "request_ts_ms": self.request_ts_ms,
            "operator_version": self.operator_version,
            "config_hash": self.config_hash,
            "seq_len": self.seq_len,
            "masked_dwell_mean": round(self.masked_dwell_mean, 8),
            "masked_dwell_l2": round(self.masked_dwell_l2, 8),
            "masked_recency_weighted_dwell": round(self.masked_recency_weighted_dwell, 8),
            "recency_weighted_ctr": round(self.recency_weighted_ctr, 8),
            "smoothed_ctr": round(self.smoothed_ctr, 8),
            "prior_ctr": round(self.prior_ctr, 8),
            "shrinkage_weight": round(self.shrinkage_weight, 6),
            "fallback_tier": self.fallback_tier,
            "used_fallback": self.used_fallback,
            "future_leak_blocked_count": self.future_leak_blocked_count,
            "quarantined_excluded_count": self.quarantined_excluded_count,
        }


@dataclass(frozen=True)
class AssembledCtrBatch:
    """Packaged leak-free CTR feature batch with cold-start markers and masked sequence tensor."""

    batch_id: str
    operator_name: str
    operator_version: str
    config_hash: str
    route_cache_hit: bool
    rows: tuple[CtrFeatureRow, ...] = field(default_factory=tuple)
    padded_tensor: PaddedSequenceTensor | None = None
    total_future_leak_blocked: int = 0
    total_quarantined_excluded: int = 0
    coldstart_fallback_count: int = 0
    batch_fingerprint: str = ""

    def to_dict(self) -> dict[str, Any]:
        return {
            "batch_id": self.batch_id,
            "operator_name": self.operator_name,
            "operator_version": self.operator_version,
            "config_hash": self.config_hash,
            "route_cache_hit": self.route_cache_hit,
            "request_count": len(self.rows),
            "total_future_leak_blocked": self.total_future_leak_blocked,
            "total_quarantined_excluded": self.total_quarantined_excluded,
            "coldstart_fallback_count": self.coldstart_fallback_count,
            "batch_fingerprint": self.batch_fingerprint,
            "rows": [r.to_dict() for r in self.rows],
            "padded_tensor": None
            if self.padded_tensor is None
            else self.padded_tensor.to_dict(),
        }


@dataclass(frozen=True)
class ParityCheckSummary:
    """Result of verifying exact numerical parity between batched and single-request assembly."""

    passed: bool
    checked_rows: int
    max_abs_diff: float
    tolerance: float

    def to_dict(self) -> dict[str, Any]:
        return {
            "passed": self.passed,
            "checked_rows": self.checked_rows,
            "max_abs_diff": self.max_abs_diff,
            "tolerance": self.tolerance,
        }
