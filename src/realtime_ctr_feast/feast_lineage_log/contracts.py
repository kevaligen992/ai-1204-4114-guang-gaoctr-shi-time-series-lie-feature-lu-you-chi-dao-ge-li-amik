"""Contracts for chained CTR feature-batch lineage commits, diffs, and audit verification."""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any


@dataclass(frozen=True)
class LineageCommitRecord:
    """Immutable audit record binding a CTR feature batch to upstream state snapshots."""

    commit_seq: int
    batch_id: str
    operator_name: str
    operator_version: str
    config_hash: str
    request_count: int
    future_leak_blocked_count: int
    quarantined_excluded_count: int
    coldstart_fallback_count: int
    watermarks_snapshot: dict[str, int] = field(default_factory=dict)
    quarantine_snapshot: dict[str, Any] = field(default_factory=dict)
    batch_fingerprint: str = ""
    prev_lineage_hash: str = ""
    lineage_hash: str = ""
    created_at_ms: int = 0

    def to_dict(self) -> dict[str, Any]:
        return {
            "commit_seq": self.commit_seq,
            "batch_id": self.batch_id,
            "operator_name": self.operator_name,
            "operator_version": self.operator_version,
            "config_hash": self.config_hash,
            "request_count": self.request_count,
            "future_leak_blocked_count": self.future_leak_blocked_count,
            "quarantined_excluded_count": self.quarantined_excluded_count,
            "coldstart_fallback_count": self.coldstart_fallback_count,
            "watermarks_snapshot": dict(self.watermarks_snapshot),
            "quarantine_snapshot": dict(self.quarantine_snapshot),
            "batch_fingerprint": self.batch_fingerprint,
            "prev_lineage_hash": self.prev_lineage_hash,
            "lineage_hash": self.lineage_hash,
            "created_at_ms": self.created_at_ms,
        }


@dataclass(frozen=True)
class LineageDiffSummary:
    """Delta report comparing two CTR feature-batch lineage commits."""

    from_batch_id: str
    to_batch_id: str
    operator_version_changed: bool
    config_hash_changed: bool
    from_operator_version: str
    to_operator_version: str
    watermark_deltas_ms: dict[str, int] = field(default_factory=dict)
    quarantine_total_delta: int = 0
    coldstart_fallback_delta: int = 0
    future_leak_blocked_delta: int = 0

    def to_dict(self) -> dict[str, Any]:
        return {
            "from_batch_id": self.from_batch_id,
            "to_batch_id": self.to_batch_id,
            "operator_version_changed": self.operator_version_changed,
            "config_hash_changed": self.config_hash_changed,
            "from_operator_version": self.from_operator_version,
            "to_operator_version": self.to_operator_version,
            "watermark_deltas_ms": dict(self.watermark_deltas_ms),
            "quarantine_total_delta": self.quarantine_total_delta,
            "coldstart_fallback_delta": self.coldstart_fallback_delta,
            "future_leak_blocked_delta": self.future_leak_blocked_delta,
        }


@dataclass(frozen=True)
class AuditVerificationResult:
    """Cryptographic hash-chain verification report across persisted lineage commits."""

    chain_valid: bool
    checked_commits: int
    broken_batch_ids: tuple[str, ...] = field(default_factory=tuple)
    head_lineage_hash: str = ""

    def to_dict(self) -> dict[str, Any]:
        return {
            "chain_valid": self.chain_valid,
            "checked_commits": self.checked_commits,
            "broken_batch_ids": list(self.broken_batch_ids),
            "head_lineage_hash": self.head_lineage_hash,
        }
