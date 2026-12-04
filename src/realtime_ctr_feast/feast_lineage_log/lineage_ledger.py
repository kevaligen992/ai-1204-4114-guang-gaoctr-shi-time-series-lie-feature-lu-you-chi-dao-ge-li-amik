"""Chained SHA-256 lineage digest, commit diffing, and tamper verification ledger."""

from __future__ import annotations

import hashlib
import json
from typing import Any, Sequence

from realtime_ctr_feast.feast_lineage_log.contracts import (
    AuditVerificationResult,
    LineageCommitRecord,
    LineageDiffSummary,
)

GENESIS_LINEAGE_HASH = "0" * 24


def compute_lineage_hash(
    batch_id: str,
    operator_name: str,
    operator_version: str,
    config_hash: str,
    request_count: int,
    future_leak_blocked_count: int,
    quarantined_excluded_count: int,
    coldstart_fallback_count: int,
    watermarks_snapshot: dict[str, int],
    quarantine_snapshot: dict[str, Any],
    batch_fingerprint: str,
    prev_lineage_hash: str,
) -> str:
    """Compute chained SHA-256 audit digest binding batch outputs to upstream state snapshots."""
    canonical = {
        "batch_id": batch_id,
        "operator_name": operator_name,
        "operator_version": operator_version,
        "config_hash": config_hash,
        "request_count": int(request_count),
        "future_leak_blocked_count": int(future_leak_blocked_count),
        "quarantined_excluded_count": int(quarantined_excluded_count),
        "coldstart_fallback_count": int(coldstart_fallback_count),
        "watermarks_snapshot": {
            str(k): int(v) for k, v in sorted(watermarks_snapshot.items())
        },
        "quarantine_snapshot": quarantine_snapshot,
        "batch_fingerprint": batch_fingerprint,
        "prev_lineage_hash": prev_lineage_hash,
    }
    raw = json.dumps(canonical, sort_keys=True, separators=(",", ":")).encode("utf-8")
    return hashlib.sha256(raw).hexdigest()[:24]


def verify_lineage_chain(
    commits: Sequence[LineageCommitRecord],
) -> AuditVerificationResult:
    """Verify hash-chain continuity and recompute every commit digest from genesis."""
    if not commits:
        return AuditVerificationResult(
            chain_valid=True,
            checked_commits=0,
            broken_batch_ids=(),
            head_lineage_hash=GENESIS_LINEAGE_HASH,
        )

    expected_prev = GENESIS_LINEAGE_HASH
    broken: list[str] = []
    head_hash = GENESIS_LINEAGE_HASH

    for rec in commits:
        recomputed = compute_lineage_hash(
            batch_id=rec.batch_id,
            operator_name=rec.operator_name,
            operator_version=rec.operator_version,
            config_hash=rec.config_hash,
            request_count=rec.request_count,
            future_leak_blocked_count=rec.future_leak_blocked_count,
            quarantined_excluded_count=rec.quarantined_excluded_count,
            coldstart_fallback_count=rec.coldstart_fallback_count,
            watermarks_snapshot=rec.watermarks_snapshot,
            quarantine_snapshot=rec.quarantine_snapshot,
            batch_fingerprint=rec.batch_fingerprint,
            prev_lineage_hash=rec.prev_lineage_hash,
        )
        if rec.prev_lineage_hash != expected_prev or rec.lineage_hash != recomputed:
            broken.append(rec.batch_id)
        expected_prev = rec.lineage_hash
        head_hash = rec.lineage_hash

    return AuditVerificationResult(
        chain_valid=(len(broken) == 0),
        checked_commits=len(commits),
        broken_batch_ids=tuple(broken),
        head_lineage_hash=head_hash,
    )


def diff_lineage_commits(
    earlier: LineageCommitRecord,
    later: LineageCommitRecord,
) -> LineageDiffSummary:
    """Compute structured delta between two lineage commits across versions and watermarks."""
    all_channels = sorted(
        set(earlier.watermarks_snapshot) | set(later.watermarks_snapshot)
    )
    wm_deltas: dict[str, int] = {}
    for ch in all_channels:
        before_wm = int(earlier.watermarks_snapshot.get(ch, 0))
        after_wm = int(later.watermarks_snapshot.get(ch, 0))
        wm_deltas[ch] = after_wm - before_wm

    q_before = int(earlier.quarantine_snapshot.get("total_quarantined", 0))
    q_after = int(later.quarantine_snapshot.get("total_quarantined", 0))

    return LineageDiffSummary(
        from_batch_id=earlier.batch_id,
        to_batch_id=later.batch_id,
        operator_version_changed=(earlier.operator_version != later.operator_version),
        config_hash_changed=(earlier.config_hash != later.config_hash),
        from_operator_version=earlier.operator_version,
        to_operator_version=later.operator_version,
        watermark_deltas_ms=wm_deltas,
        quarantine_total_delta=q_after - q_before,
        coldstart_fallback_delta=(
            later.coldstart_fallback_count - earlier.coldstart_fallback_count
        ),
        future_leak_blocked_delta=(
            later.future_leak_blocked_count - earlier.future_leak_blocked_count
        ),
    )


def build_manifest_payload(
    commits: Sequence[LineageCommitRecord],
    verification: AuditVerificationResult,
) -> dict[str, Any]:
    """Build atomic JSON manifest payload summarizing the lineage ledger state."""
    latest = commits[-1].to_dict() if commits else None
    return {
        "total_commits": len(commits),
        "chain_valid": verification.chain_valid,
        "head_lineage_hash": verification.head_lineage_hash,
        "latest_commit": latest,
    }
