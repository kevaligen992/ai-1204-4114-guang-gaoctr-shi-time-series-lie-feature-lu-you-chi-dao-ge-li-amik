"""Monotonic watermark advancement and half-open [start, end) window bucketing engine (TRAP-23)."""

from __future__ import annotations

import hashlib
from typing import Iterable

from realtime_ctr_feast.core import FeastError, WatermarkRegressionError
from realtime_ctr_feast.event_watermark_intake.contracts import (
    AdStreamEvent,
    WindowBucketSpec,
)


def compute_half_open_bucket(event_ts_ms: int, bucket_size_ms: int) -> WindowBucketSpec:
    """Assign event_ts_ms into half-open window [win_start, win_end) (TRAP-23).

    A timestamp sitting exactly on a boundary (event_ts_ms % bucket_size_ms == 0)
    is strictly placed into the window starting at event_ts_ms, never in the
    preceding window, eliminating boundary double-counting.
    """
    if bucket_size_ms <= 0:
        raise FeastError(f"bucket_size_ms must be positive, got {bucket_size_ms}")
    if event_ts_ms < 0:
        raise FeastError(f"event_ts_ms must be non-negative, got {event_ts_ms}")
    win_start = (event_ts_ms // bucket_size_ms) * bucket_size_ms
    win_end = win_start + bucket_size_ms
    return WindowBucketSpec(start_ms=win_start, end_ms=win_end)


def partition_events_into_buckets(
    events: Iterable[AdStreamEvent],
    bucket_size_ms: int,
) -> dict[WindowBucketSpec, list[AdStreamEvent]]:
    """Group events into disjoint half-open buckets preserving arrival order."""
    grouped: dict[WindowBucketSpec, list[AdStreamEvent]] = {}
    for event in events:
        bucket = compute_half_open_bucket(event.event_ts_ms, bucket_size_ms)
        grouped.setdefault(bucket, []).append(event)
    return grouped


def slice_half_open_range(
    events: Iterable[AdStreamEvent],
    window_start_ms: int,
    window_end_ms: int,
) -> list[AdStreamEvent]:
    """Filter events strictly within half-open interval [window_start_ms, window_end_ms)."""
    spec = WindowBucketSpec(start_ms=window_start_ms, end_ms=window_end_ms)
    selected = [ev for ev in events if spec.contains(ev.event_ts_ms)]
    selected.sort(key=lambda item: (item.event_ts_ms, item.event_id))
    return selected


def compute_dedup_key(event: AdStreamEvent) -> str:
    """Build deterministic idempotency fingerprint for an ad stream event."""
    canonical = (
        f"{event.channel_id}|{event.user_id}|{event.ad_id}|"
        f"{event.event_kind.value}|{event.event_ts_ms}|{event.event_id}"
    )
    return hashlib.sha256(canonical.encode("utf-8")).hexdigest()[:24]


def advance_monotonic_watermark(
    current_watermark_ms: int,
    observed_event_ts_ms: int,
    explicit_floor_ms: int | None = None,
) -> int:
    """Advance channel watermark monotonically; reject explicit backward resets."""
    if explicit_floor_ms is not None and explicit_floor_ms < current_watermark_ms:
        raise WatermarkRegressionError(
            f"Explicit watermark floor {explicit_floor_ms} regresses below {current_watermark_ms}"
        )
    candidate = max(current_watermark_ms, observed_event_ts_ms)
    if explicit_floor_ms is not None:
        candidate = max(candidate, explicit_floor_ms)
    return candidate


def evaluate_event_lateness(
    event_ts_ms: int,
    current_watermark_ms: int,
    allowed_lateness_ms: int,
) -> tuple[bool, int]:
    """Determine if an event falls behind the allowed lateness cutoff.

    Returns:
        (is_late, lateness_ms) where lateness_ms = max(0, cutoff - event_ts_ms)
        when late, else max(0, current_watermark_ms - event_ts_ms).
    """
    if allowed_lateness_ms < 0:
        raise FeastError(f"allowed_lateness_ms must be >= 0, got {allowed_lateness_ms}")
    cutoff_ms = current_watermark_ms - allowed_lateness_ms
    if event_ts_ms < cutoff_ms:
        return True, current_watermark_ms - event_ts_ms
    return False, max(0, current_watermark_ms - event_ts_ms)


def evaluate_stream_batch(
    events: Iterable[AdStreamEvent],
    initial_watermarks: dict[str, int],
    allowed_lateness_ms: int,
    bucket_size_ms: int,
) -> tuple[
    dict[str, int],
    list[tuple[AdStreamEvent, WindowBucketSpec, str]],
    list[tuple[AdStreamEvent, int]],
]:
    """Evaluate an ordered stream batch, advancing watermarks and flagging late events.

    Events are checked against the channel's current watermark before advancing it
    so out-of-order delayed clicks arriving after high-watermark impressions are
    accurately separated from online serving state.
    """
    watermarks = dict(initial_watermarks)
    accepted: list[tuple[AdStreamEvent, WindowBucketSpec, str]] = []
    late: list[tuple[AdStreamEvent, int]] = []
    seen_keys: set[str] = set()

    for event in events:
        dedup_key = compute_dedup_key(event)
        if dedup_key in seen_keys:
            continue
        seen_keys.add(dedup_key)

        current_wm = watermarks.get(event.channel_id, 0)
        if current_wm == 0:
            new_wm = advance_monotonic_watermark(0, event.event_ts_ms)
            watermarks[event.channel_id] = new_wm
            bucket = compute_half_open_bucket(event.event_ts_ms, bucket_size_ms)
            accepted.append((event, bucket, dedup_key))
            continue

        is_late, _ = evaluate_event_lateness(
            event.event_ts_ms, current_wm, allowed_lateness_ms
        )
        if is_late:
            late.append((event, current_wm))
            continue

        watermarks[event.channel_id] = advance_monotonic_watermark(
            current_wm, event.event_ts_ms
        )
        bucket = compute_half_open_bucket(event.event_ts_ms, bucket_size_ms)
        accepted.append((event, bucket, dedup_key))

    return watermarks, accepted, late
