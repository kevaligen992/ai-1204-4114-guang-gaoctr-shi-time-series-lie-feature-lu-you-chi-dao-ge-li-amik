"""Dynamic sequence right-padding and strictly masked pooling for batch-vs-single invariance (TRAP-53)."""

from __future__ import annotations

import hashlib
import json
import math
from typing import Sequence

from realtime_ctr_feast.coldstart_prior_fill.contracts import ColdStartFallbackResult
from realtime_ctr_feast.core import BatchParityError
from realtime_ctr_feast.ctr_batch_packager.contracts import (
    CtrFeatureRow,
    PaddedSequenceTensor,
    ParityCheckSummary,
)
from realtime_ctr_feast.sequence_window_agg.contracts import SequenceWindowFeatures


def build_padded_sequence_tensor(
    seq_features_list: Sequence[SequenceWindowFeatures],
    pad_value: float = 0.0,
) -> PaddedSequenceTensor:
    """Right-pad variable-length dwell and recency sequences with explicit 1/0 validity masks (TRAP-53)."""
    batch_size = len(seq_features_list)
    if batch_size == 0:
        return PaddedSequenceTensor(
            batch_size=0,
            padded_seq_len=0,
            dwell_matrix=(),
            recency_weight_matrix=(),
            validity_mask=(),
        )

    max_len = max((len(feat.scaled_dwell_seq) for feat in seq_features_list), default=0)
    dwell_rows: list[tuple[float, ...]] = []
    weight_rows: list[tuple[float, ...]] = []
    mask_rows: list[tuple[int, ...]] = []

    for feat in seq_features_list:
        cur_len = len(feat.scaled_dwell_seq)
        pad_n = max_len - cur_len
        dwell_row = tuple(feat.scaled_dwell_seq) + (float(pad_value),) * pad_n
        weight_row = tuple(feat.recency_weight_seq) + (0.0,) * pad_n
        mask_row = (1,) * cur_len + (0,) * pad_n
        dwell_rows.append(dwell_row)
        weight_rows.append(weight_row)
        mask_rows.append(mask_row)

    return PaddedSequenceTensor(
        batch_size=batch_size,
        padded_seq_len=max_len,
        dwell_matrix=tuple(dwell_rows),
        recency_weight_matrix=tuple(weight_rows),
        validity_mask=tuple(mask_rows),
    )


def compute_masked_sequence_reductions(
    dwell_row: Sequence[float],
    weight_row: Sequence[float],
    mask_row: Sequence[int],
) -> tuple[float, float, float]:
    """Compute masked mean, masked L2 norm, and recency-weighted masked dwell average (TRAP-53).

    Because padded positions have mask_row[i] == 0 and are strictly excluded from
    both numerator and denominator, increasing padded_seq_len in a batch produces
    bit-for-bit identical statistics compared to single-request inference.
    """
    valid_count = 0
    dwell_sum = 0.0
    dwell_sq_sum = 0.0
    weighted_sum = 0.0
    weight_total = 0.0

    for val, weight, is_valid in zip(dwell_row, weight_row, mask_row):
        if is_valid != 1:
            continue
        v = float(val)
        w = max(0.0, float(weight))
        valid_count += 1
        dwell_sum += v
        dwell_sq_sum += v * v
        weighted_sum += v * w
        weight_total += w

    if valid_count == 0:
        return 0.0, 0.0, 0.0

    masked_mean = dwell_sum / float(valid_count)
    masked_l2 = math.sqrt(max(0.0, dwell_sq_sum))
    weighted_dwell = weighted_sum / weight_total if weight_total > 0.0 else masked_mean
    return masked_mean, masked_l2, weighted_dwell


def assemble_feature_rows_from_tensor(
    seq_features_list: Sequence[SequenceWindowFeatures],
    fallback_results: Sequence[ColdStartFallbackResult],
    tensor: PaddedSequenceTensor,
) -> tuple[CtrFeatureRow, ...]:
    """Combine masked sequence reductions with Bayesian cold-start fallback into CtrFeatureRow objects."""
    if len(seq_features_list) != len(fallback_results) or len(seq_features_list) != tensor.batch_size:
        raise BatchParityError(
            "Batch input lengths mismatch between sequence features, fallbacks, and padded tensor"
        )

    rows: list[CtrFeatureRow] = []
    for idx, (seq_feat, fb) in enumerate(zip(seq_features_list, fallback_results)):
        m_mean, m_l2, m_w_dwell = compute_masked_sequence_reductions(
            tensor.dwell_matrix[idx],
            tensor.recency_weight_matrix[idx],
            tensor.validity_mask[idx],
        )
        rows.append(
            CtrFeatureRow(
                request_id=seq_feat.request_id,
                user_id=seq_feat.user_id,
                ad_id=seq_feat.ad_id,
                request_ts_ms=seq_feat.request_ts_ms,
                operator_version=seq_feat.operator_version,
                config_hash=seq_feat.config_hash,
                seq_len=seq_feat.seq_len,
                masked_dwell_mean=m_mean,
                masked_dwell_l2=m_l2,
                masked_recency_weighted_dwell=m_w_dwell,
                recency_weighted_ctr=seq_feat.recency_weighted_ctr,
                smoothed_ctr=fb.smoothed_ctr,
                prior_ctr=fb.prior_ctr,
                shrinkage_weight=fb.shrinkage_weight,
                fallback_tier=fb.fallback_tier.value,
                used_fallback=fb.used_fallback,
                future_leak_blocked_count=seq_feat.future_leak_blocked_count,
                quarantined_excluded_count=seq_feat.quarantined_excluded_count,
            )
        )
    return tuple(rows)


def compute_batch_fingerprint(
    operator_name: str,
    operator_version: str,
    config_hash: str,
    rows: Sequence[CtrFeatureRow],
) -> str:
    """Compute canonical SHA-256 fingerprint over packaged CTR batch outputs."""
    payload = {
        "operator_name": operator_name,
        "operator_version": operator_version,
        "config_hash": config_hash,
        "rows": [r.to_dict() for r in rows],
    }
    raw = json.dumps(payload, sort_keys=True, separators=(",", ":")).encode("utf-8")
    return hashlib.sha256(raw).hexdigest()[:24]


def check_batch_vs_single_parity(
    batched_rows: Sequence[CtrFeatureRow],
    single_rows: Sequence[CtrFeatureRow],
    tolerance: float = 1e-12,
    raise_on_failure: bool = False,
) -> ParityCheckSummary:
    """Verify exact numerical invariance between batched padded outputs and single-item outputs (TRAP-53)."""
    if len(batched_rows) != len(single_rows):
        raise BatchParityError(
            f"Parity check count mismatch: batch={len(batched_rows)} vs single={len(single_rows)}"
        )

    max_diff = 0.0
    for b_row, s_row in zip(batched_rows, single_rows):
        if b_row.request_id != s_row.request_id or b_row.fallback_tier != s_row.fallback_tier:
            raise BatchParityError(
                f"Metadata mismatch on request {b_row.request_id} vs {s_row.request_id}"
            )
        for bv, sv in zip(b_row.numeric_vector(), s_row.numeric_vector()):
            diff = abs(bv - sv)
            if diff > max_diff:
                max_diff = diff

    passed = max_diff <= tolerance
    if not passed and raise_on_failure:
        raise BatchParityError(
            f"Batch-vs-single parity drift {max_diff:.3e} exceeds tolerance {tolerance:.3e}"
        )
    return ParityCheckSummary(
        passed=passed,
        checked_rows=len(batched_rows),
        max_abs_diff=max_diff,
        tolerance=tolerance,
    )
