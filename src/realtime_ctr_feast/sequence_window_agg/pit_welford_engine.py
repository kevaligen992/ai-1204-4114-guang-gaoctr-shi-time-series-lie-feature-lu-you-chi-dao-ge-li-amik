"""Strict point-in-time sequence slicing (TRAP-42) and Welford dwell scaling (TRAP-32)."""

from __future__ import annotations

import math
from typing import Iterable, Sequence

from realtime_ctr_feast.core import TemporalLeakError
from realtime_ctr_feast.event_watermark_intake.contracts import AdStreamEvent, EventKind
from realtime_ctr_feast.operator_version_router.contracts import OperatorVersionSpec
from realtime_ctr_feast.sequence_window_agg.contracts import (
    AdServeRequest,
    PointInTimeSequence,
    SequenceWindowFeatures,
    WelfordRunningStats,
)


def compute_welford_stats(values: Sequence[float], ddof: int = 0) -> WelfordRunningStats:
    """Compute numerically stable mean and variance via Welford's one-pass recurrence (TRAP-32).

    Avoids catastrophic cancellation from naive E[x^2] - E[x]^2 when inputs carry
    large baseline offsets (e.g., 1e9 + delta) and clamps negative floating rounding
    noise strictly to 0.0.
    """
    n = 0
    mean = 0.0
    m2 = 0.0
    for raw in values:
        val = float(raw)
        if not math.isfinite(val):
            continue
        n += 1
        delta = val - mean
        mean += delta / float(n)
        delta2 = val - mean
        m2 += delta * delta2

    if n == 0:
        return WelfordRunningStats(count=0, mean=0.0, variance=0.0, std=0.0)
    if n <= ddof:
        return WelfordRunningStats(count=n, mean=mean, variance=0.0, std=0.0)
    variance = max(0.0, m2 / float(n - ddof))
    return WelfordRunningStats(
        count=n,
        mean=mean,
        variance=variance,
        std=math.sqrt(variance),
    )


def scale_dwell_with_welford(
    values: Sequence[float],
    clip_z: float = 4.0,
    eps: float = 1e-9,
) -> tuple[WelfordRunningStats, tuple[float, ...]]:
    """Standardize dwell sequence using Welford stats with zero-variance protection (TRAP-32).

    When all dwell samples are identical (std <= eps), returns exact 0.0 Z-scores
    rather than dividing by zero or emitting NaN/Inf.
    """
    stats = compute_welford_stats(values, ddof=0)
    if stats.count == 0:
        return stats, ()
    if stats.std <= eps:
        return stats, tuple(0.0 for _ in values)

    bound = abs(float(clip_z))
    scaled: list[float] = []
    for raw in values:
        val = float(raw)
        if not math.isfinite(val):
            scaled.append(0.0)
            continue
        z = (val - stats.mean) / stats.std
        if z > bound:
            z = bound
        elif z < -bound:
            z = -bound
        scaled.append(z)
    return stats, tuple(scaled)


def filter_point_in_time_events(
    request: AdServeRequest,
    candidate_events: Iterable[AdStreamEvent],
    lookback_ms: int,
    max_seq_len: int,
    strict_raise_on_leak: bool = False,
) -> tuple[list[AdStreamEvent], int]:
    """Filter events strictly within [request_ts_ms - lookback_ms, request_ts_ms) (TRAP-42).

    Any event with event_ts_ms >= request_ts_ms is blocked to prevent temporal
    data leakage from future impressions/clicks into online CTR features.
    """
    lookback_start = max(0, request.request_ts_ms - int(lookback_ms))
    valid: list[AdStreamEvent] = []
    future_blocked = 0

    for event in candidate_events:
        if event.user_id != request.user_id:
            continue
        if event.event_ts_ms >= request.request_ts_ms:
            future_blocked += 1
            if strict_raise_on_leak:
                raise TemporalLeakError(
                    f"Future event {event.event_id} at {event.event_ts_ms} >= "
                    f"request_ts_ms {request.request_ts_ms}"
                )
            continue
        if event.event_ts_ms < lookback_start:
            continue
        valid.append(event)

    valid.sort(key=lambda item: (item.event_ts_ms, item.event_id))
    if len(valid) > max_seq_len:
        valid = valid[-max_seq_len:]
    return valid, future_blocked


def compute_recency_weight(age_ms: int, half_life_ms: int) -> float:
    """Compute bounded exponential recency decay weight exp(-ln(2) * age / half_life)."""
    if age_ms <= 0:
        return 1.0
    exponent = -math.log(2.0) * (float(age_ms) / float(max(1, half_life_ms)))
    return max(1e-6, min(1.0, math.exp(max(-60.0, exponent))))


def aggregate_point_in_time_features(
    request: AdServeRequest,
    candidate_events: Iterable[AdStreamEvent],
    spec: OperatorVersionSpec,
    quarantined_excluded_count: int = 0,
    strict_raise_on_leak: bool = False,
) -> tuple[PointInTimeSequence, SequenceWindowFeatures]:
    """Build point-in-time behavioral sequence and Welford-scaled CTR features."""
    eligible, future_blocked = filter_point_in_time_events(
        request=request,
        candidate_events=candidate_events,
        lookback_ms=spec.lookback_ms,
        max_seq_len=spec.max_seq_len,
        strict_raise_on_leak=strict_raise_on_leak,
    )

    event_ids: list[str] = []
    dwells: list[float] = []
    weights: list[float] = []
    click_flags: list[int] = []

    impression_count = 0
    click_count = 0
    same_ad_clicks = 0
    same_cat_clicks = 0
    weighted_clicks = 0.0
    weighted_total = 0.0

    for ev in eligible:
        age_ms = request.request_ts_ms - ev.event_ts_ms
        weight = compute_recency_weight(age_ms, spec.recency_half_life_ms)
        is_click = 1 if ev.event_kind in (EventKind.CLICK, EventKind.CONVERSION) else 0
        if ev.event_kind == EventKind.IMPRESSION:
            impression_count += 1
        elif is_click:
            click_count += 1
            if ev.ad_id == request.ad_id:
                same_ad_clicks += 1
            if ev.category_id == request.category_id:
                same_cat_clicks += 1

        event_ids.append(ev.event_id)
        dwells.append(ev.dwell_ms)
        weights.append(weight)
        click_flags.append(is_click)
        weighted_clicks += weight * float(is_click)
        weighted_total += weight

    denom_impr = max(impression_count, click_count)
    raw_ctr: float | None = (
        float(click_count) / float(denom_impr) if denom_impr > 0 else None
    )
    recency_weighted_ctr = (
        weighted_clicks / weighted_total if weighted_total > 0.0 else 0.0
    )
    dwell_stats, scaled_dwell = scale_dwell_with_welford(
        dwells, clip_z=spec.dwell_clip_z
    )

    lookback_start = max(0, request.request_ts_ms - spec.lookback_ms)
    pit_seq = PointInTimeSequence(
        request_id=request.request_id,
        user_id=request.user_id,
        request_ts_ms=request.request_ts_ms,
        lookback_start_ms=lookback_start,
        event_ids=tuple(event_ids),
        dwell_values_ms=tuple(dwells),
        recency_weights=tuple(weights),
        click_indicators=tuple(click_flags),
        future_leak_blocked_count=future_blocked,
        quarantined_excluded_count=quarantined_excluded_count,
    )
    features = SequenceWindowFeatures(
        request_id=request.request_id,
        user_id=request.user_id,
        ad_id=request.ad_id,
        request_ts_ms=request.request_ts_ms,
        operator_version=spec.version_tag,
        config_hash=spec.config_hash,
        seq_len=len(eligible),
        impression_count=impression_count,
        click_count=click_count,
        same_ad_click_count=same_ad_clicks,
        same_category_click_count=same_cat_clicks,
        raw_ctr=raw_ctr,
        recency_weighted_ctr=recency_weighted_ctr,
        dwell_stats=dwell_stats,
        scaled_dwell_seq=scaled_dwell,
        recency_weight_seq=tuple(weights),
        future_leak_blocked_count=future_blocked,
        quarantined_excluded_count=quarantined_excluded_count,
    )
    return pit_seq, features
