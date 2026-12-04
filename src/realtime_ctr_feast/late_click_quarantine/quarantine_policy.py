"""Quarantine classification, attribution decay weighting, and online-serving isolation mask."""

from __future__ import annotations

import math
from typing import Iterable

from realtime_ctr_feast.core import FeastError
from realtime_ctr_feast.event_watermark_intake.contracts import AdStreamEvent, EventKind
from realtime_ctr_feast.late_click_quarantine.contracts import (
    BackfillEligibility,
    QuarantineReason,
    QuarantinedClickRecord,
)


def compute_attribution_decay_weight(
    lateness_ms: int,
    half_life_ms: int = 3_600_000,
) -> float:
    """Compute bounded exponential attribution decay weight in (0, 1] for delayed events."""
    if half_life_ms <= 0:
        raise FeastError(f"half_life_ms must be positive, got {half_life_ms}")
    clamped_lag = max(0, int(lateness_ms))
    if clamped_lag == 0:
        return 1.0
    exponent = -math.log(2.0) * (clamped_lag / float(half_life_ms))
    weight = math.exp(max(-60.0, exponent))
    return max(1e-6, min(1.0, weight))


def classify_late_event(
    event: AdStreamEvent,
    watermark_at_arrival_ms: int,
    max_replay_lag_ms: int = 86_400_000,
    is_duplicate: bool = False,
) -> tuple[QuarantineReason, BackfillEligibility, int, float]:
    """Classify a late telemetry event and assign its offline backfill eligibility."""
    if max_replay_lag_ms <= 0:
        raise FeastError(f"max_replay_lag_ms must be positive, got {max_replay_lag_ms}")
    lateness_ms = max(0, int(watermark_at_arrival_ms) - int(event.event_ts_ms))
    decay_weight = compute_attribution_decay_weight(lateness_ms)

    if is_duplicate:
        return (
            QuarantineReason.DUPLICATE_LATE_ARRIVAL,
            BackfillEligibility.DROP_EXPIRED,
            lateness_ms,
            0.0,
        )

    if lateness_ms > max_replay_lag_ms:
        return (
            QuarantineReason.EXPIRED_BEYOND_REPLAY_HORIZON,
            BackfillEligibility.DROP_EXPIRED,
            lateness_ms,
            decay_weight,
        )

    if event.event_kind in (EventKind.CLICK, EventKind.CONVERSION):
        return (
            QuarantineReason.DELAYED_ATTRIBUTION_CLICK,
            BackfillEligibility.ELIGIBLE_OFFLINE_BACKFILL,
            lateness_ms,
            decay_weight,
        )

    return (
        QuarantineReason.LATE_IMPRESSION_ECHO,
        BackfillEligibility.ELIGIBLE_OFFLINE_BACKFILL,
        lateness_ms,
        decay_weight,
    )


def build_quarantine_record(
    event: AdStreamEvent,
    watermark_at_arrival_ms: int,
    max_replay_lag_ms: int = 86_400_000,
    is_duplicate: bool = False,
) -> QuarantinedClickRecord:
    """Create a normalized QuarantinedClickRecord ready for SQLite WAL persistence."""
    reason, eligibility, lateness_ms, decay_weight = classify_late_event(
        event=event,
        watermark_at_arrival_ms=watermark_at_arrival_ms,
        max_replay_lag_ms=max_replay_lag_ms,
        is_duplicate=is_duplicate,
    )
    return QuarantinedClickRecord(
        event_id=event.event_id,
        channel_id=event.channel_id,
        user_id=event.user_id,
        ad_id=event.ad_id,
        event_kind=event.event_kind.value,
        event_ts_ms=event.event_ts_ms,
        ingest_ts_ms=event.ingest_ts_ms,
        watermark_at_arrival_ms=int(watermark_at_arrival_ms),
        lateness_ms=lateness_ms,
        quarantine_reason=reason,
        decay_weight=decay_weight,
        backfill_eligible=(eligibility == BackfillEligibility.ELIGIBLE_OFFLINE_BACKFILL),
        replayed_offline=False,
    )


def apply_online_isolation_filter(
    candidate_events: Iterable[AdStreamEvent],
    quarantined_event_ids: set[str],
) -> tuple[list[AdStreamEvent], list[str]]:
    """Strip any quarantined event IDs so delayed clicks never pollute online CTR numerators."""
    clean_events: list[AdStreamEvent] = []
    excluded_ids: list[str] = []
    for event in candidate_events:
        if event.event_id in quarantined_event_ids:
            excluded_ids.append(event.event_id)
        else:
            clean_events.append(event)
    return clean_events, excluded_ids


def summarize_quarantine_records(
    records: Iterable[QuarantinedClickRecord],
) -> tuple[int, int, int, int, int, dict[str, int], dict[str, int]]:
    """Aggregate quarantine counts and max lateness for audit and lineage reporting."""
    total = 0
    pending_backfill = 0
    replayed = 0
    expired = 0
    max_lateness = 0
    by_channel: dict[str, int] = {}
    by_reason: dict[str, int] = {}

    for rec in records:
        total += 1
        if rec.lateness_ms > max_lateness:
            max_lateness = rec.lateness_ms
        by_channel[rec.channel_id] = by_channel.get(rec.channel_id, 0) + 1
        rkey = rec.quarantine_reason.value
        by_reason[rkey] = by_reason.get(rkey, 0) + 1
        if rec.replayed_offline:
            replayed += 1
        elif rec.backfill_eligible:
            pending_backfill += 1
        else:
            expired += 1

    return total, pending_backfill, replayed, expired, max_lateness, by_channel, by_reason
