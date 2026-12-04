"""Contracts for CTR feature-operator version registry, effective windows, and cache stats."""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any

from realtime_ctr_feast.core import OperatorConflictError


@dataclass(frozen=True)
class EffectiveWindow:
    """Half-open operator validity interval [effective_from_ms, effective_to_ms)."""

    effective_from_ms: int
    effective_to_ms: int

    def __post_init__(self) -> None:
        if self.effective_from_ms < 0 or self.effective_to_ms <= self.effective_from_ms:
            raise OperatorConflictError(
                f"Invalid effective window [{self.effective_from_ms}, {self.effective_to_ms})"
            )

    def contains(self, ts_ms: int) -> bool:
        return self.effective_from_ms <= ts_ms < self.effective_to_ms

    def overlaps(self, other: "EffectiveWindow") -> bool:
        return (
            self.effective_from_ms < other.effective_to_ms
            and other.effective_from_ms < self.effective_to_ms
        )

    def to_dict(self) -> dict[str, int]:
        return {
            "effective_from_ms": self.effective_from_ms,
            "effective_to_ms": self.effective_to_ms,
        }


@dataclass(frozen=True)
class OperatorVersionSpec:
    """Immutable specification of a CTR real-time sequence feature operator version."""

    operator_name: str
    version_tag: str
    effective_from_ms: int
    effective_to_ms: int
    lookback_ms: int
    max_seq_len: int
    recency_half_life_ms: int
    dwell_clip_z: float
    prior_strength_m: float
    config_hash: str = ""
    is_active: bool = False
    activated_at_ms: int = 0

    def __post_init__(self) -> None:
        if not self.operator_name.strip() or not self.version_tag.strip():
            raise OperatorConflictError("operator_name and version_tag must be non-empty")
        EffectiveWindow(self.effective_from_ms, self.effective_to_ms)
        if self.lookback_ms <= 0:
            raise OperatorConflictError(f"lookback_ms must be > 0, got {self.lookback_ms}")
        if self.max_seq_len <= 0:
            raise OperatorConflictError(f"max_seq_len must be > 0, got {self.max_seq_len}")
        if self.recency_half_life_ms <= 0:
            raise OperatorConflictError(
                f"recency_half_life_ms must be > 0, got {self.recency_half_life_ms}"
            )
        if self.dwell_clip_z <= 0.0:
            raise OperatorConflictError(f"dwell_clip_z must be > 0, got {self.dwell_clip_z}")
        if self.prior_strength_m <= 0.0:
            raise OperatorConflictError(
                f"prior_strength_m must be > 0, got {self.prior_strength_m}"
            )

    @property
    def window(self) -> EffectiveWindow:
        return EffectiveWindow(self.effective_from_ms, self.effective_to_ms)

    def params_dict(self) -> dict[str, Any]:
        return {
            "lookback_ms": self.lookback_ms,
            "max_seq_len": self.max_seq_len,
            "recency_half_life_ms": self.recency_half_life_ms,
            "dwell_clip_z": self.dwell_clip_z,
            "prior_strength_m": self.prior_strength_m,
        }

    @classmethod
    def from_dict(cls, raw: dict[str, Any]) -> "OperatorVersionSpec":
        return cls(
            operator_name=str(raw["operator_name"]),
            version_tag=str(raw["version_tag"]),
            effective_from_ms=int(raw["effective_from_ms"]),
            effective_to_ms=int(raw["effective_to_ms"]),
            lookback_ms=int(raw.get("lookback_ms", 1_800_000)),
            max_seq_len=int(raw.get("max_seq_len", 12)),
            recency_half_life_ms=int(raw.get("recency_half_life_ms", 300_000)),
            dwell_clip_z=float(raw.get("dwell_clip_z", 4.0)),
            prior_strength_m=float(raw.get("prior_strength_m", 20.0)),
            config_hash=str(raw.get("config_hash", "")),
            is_active=bool(raw.get("is_active", False)),
            activated_at_ms=int(raw.get("activated_at_ms", 0)),
        )

    def to_dict(self) -> dict[str, Any]:
        return {
            "operator_name": self.operator_name,
            "version_tag": self.version_tag,
            "effective_from_ms": self.effective_from_ms,
            "effective_to_ms": self.effective_to_ms,
            "lookback_ms": self.lookback_ms,
            "max_seq_len": self.max_seq_len,
            "recency_half_life_ms": self.recency_half_life_ms,
            "dwell_clip_z": self.dwell_clip_z,
            "prior_strength_m": self.prior_strength_m,
            "config_hash": self.config_hash,
            "is_active": self.is_active,
            "activated_at_ms": self.activated_at_ms,
        }


@dataclass(frozen=True)
class RouteResolution:
    """Resolved active operator plan returned by the version router."""

    spec: OperatorVersionSpec
    cache_hit: bool
    resolved_by: str
    compiled_decay_lambda: float

    def to_dict(self) -> dict[str, Any]:
        return {
            "spec": self.spec.to_dict(),
            "cache_hit": self.cache_hit,
            "resolved_by": self.resolved_by,
            "compiled_decay_lambda": round(self.compiled_decay_lambda, 10),
        }


@dataclass(frozen=True)
class CacheStats:
    """Observability metrics for config-hash keyed operator route cache."""

    hits: int
    misses: int
    invalidations: int
    active_entries: int

    def to_dict(self) -> dict[str, int]:
        return {
            "hits": self.hits,
            "misses": self.misses,
            "invalidations": self.invalidations,
            "active_entries": self.active_entries,
        }
