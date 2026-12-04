"""Effective-window conflict detection (TRAP-25) and config-hash route cache (TRAP-54)."""

from __future__ import annotations

import hashlib
import json
import math
from dataclasses import replace
from typing import Iterable

from realtime_ctr_feast.core import OperatorConflictError
from realtime_ctr_feast.operator_version_router.contracts import (
    CacheStats,
    EffectiveWindow,
    OperatorVersionSpec,
)


def compute_operator_config_hash(spec: OperatorVersionSpec) -> str:
    """Compute canonical SHA-256 fingerprint over operator identity, window, and parameters."""
    canonical_payload = {
        "operator_name": spec.operator_name,
        "version_tag": spec.version_tag,
        "effective_from_ms": spec.effective_from_ms,
        "effective_to_ms": spec.effective_to_ms,
        "lookback_ms": spec.lookback_ms,
        "max_seq_len": spec.max_seq_len,
        "recency_half_life_ms": spec.recency_half_life_ms,
        "dwell_clip_z": round(float(spec.dwell_clip_z), 8),
        "prior_strength_m": round(float(spec.prior_strength_m), 8),
    }
    encoded = json.dumps(canonical_payload, sort_keys=True, separators=(",", ":")).encode("utf-8")
    return hashlib.sha256(encoded).hexdigest()[:24]


def attach_config_hash(spec: OperatorVersionSpec) -> OperatorVersionSpec:
    """Return a copy of spec populated with its deterministic config_hash."""
    digest = compute_operator_config_hash(spec)
    return replace(spec, config_hash=digest)


def validate_no_window_conflict(
    candidate: OperatorVersionSpec,
    existing_specs: Iterable[OperatorVersionSpec],
) -> None:
    """Reject overlapping half-open effective windows for the same operator (TRAP-25).

    Adjacent half-open intervals [t0, t1) and [t1, t2) do NOT overlap because
    t1 is excluded from the earlier window and included in the later window.
    Any strict intersection raises OperatorConflictError.
    """
    cand_win: EffectiveWindow = candidate.window
    for existing in existing_specs:
        if existing.operator_name != candidate.operator_name:
            continue
        if existing.version_tag == candidate.version_tag:
            continue
        if cand_win.overlaps(existing.window):
            raise OperatorConflictError(
                f"Effective window conflict for operator '{candidate.operator_name}': "
                f"candidate {candidate.version_tag} [{cand_win.effective_from_ms}, "
                f"{cand_win.effective_to_ms}) overlaps existing {existing.version_tag} "
                f"[{existing.effective_from_ms}, {existing.effective_to_ms})"
            )


def compile_decay_lambda(recency_half_life_ms: int) -> float:
    """Compile continuous exponential decay constant ln(2) / half_life_ms."""
    if recency_half_life_ms <= 0:
        raise OperatorConflictError(
            f"recency_half_life_ms must be > 0, got {recency_half_life_ms}"
        )
    return math.log(2.0) / float(recency_half_life_ms)


class ConfigHashRouteCache:
    """In-memory compiled operator route cache keyed by config_hash (TRAP-54).

    Guarantees that any parameter update or version activation alters the
    config_hash key and invalidates stale compiled route entries immediately.
    """

    def __init__(self) -> None:
        self._entries: dict[tuple[str, str], tuple[OperatorVersionSpec, float]] = {}
        self._active_hash_by_operator: dict[str, str] = {}
        self._hits = 0
        self._misses = 0
        self._invalidations = 0

    def get_or_compile(
        self,
        spec: OperatorVersionSpec,
    ) -> tuple[OperatorVersionSpec, float, bool]:
        """Look up compiled route by (operator_name, config_hash); evict stale hashes."""
        expected_hash = compute_operator_config_hash(spec)
        normalized = replace(spec, config_hash=expected_hash)
        key = (normalized.operator_name, expected_hash)

        prev_hash = self._active_hash_by_operator.get(normalized.operator_name)
        if prev_hash is not None and prev_hash != expected_hash:
            self._entries.pop((normalized.operator_name, prev_hash), None)
            self._invalidations += 1

        cached = self._entries.get(key)
        if cached is not None:
            self._hits += 1
            return cached[0], cached[1], True

        self._misses += 1
        decay_lambda = compile_decay_lambda(normalized.recency_half_life_ms)
        self._entries[key] = (normalized, decay_lambda)
        self._active_hash_by_operator[normalized.operator_name] = expected_hash
        return normalized, decay_lambda, False

    def invalidate_operator(self, operator_name: str) -> int:
        """Evict all cached entries for operator_name on version switch or config edit."""
        stale_keys = [k for k in self._entries if k[0] == operator_name]
        for key in stale_keys:
            del self._entries[key]
        self._active_hash_by_operator.pop(operator_name, None)
        if stale_keys:
            self._invalidations += len(stale_keys)
        return len(stale_keys)

    def clear(self) -> int:
        count = len(self._entries)
        self._entries.clear()
        self._active_hash_by_operator.clear()
        self._invalidations += count
        return count

    def stats(self) -> CacheStats:
        return CacheStats(
            hits=self._hits,
            misses=self._misses,
            invalidations=self._invalidations,
            active_entries=len(self._entries),
        )
