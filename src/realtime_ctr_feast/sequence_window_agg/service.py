"""Service facade for leak-free point-in-time click-sequence feature aggregation."""

from __future__ import annotations

from typing import Iterable

from realtime_ctr_feast.event_watermark_intake.contracts import AdStreamEvent
from realtime_ctr_feast.event_watermark_intake.service import WatermarkIntakeService
from realtime_ctr_feast.late_click_quarantine.service import LateClickQuarantineService
from realtime_ctr_feast.operator_version_router.contracts import OperatorVersionSpec
from realtime_ctr_feast.sequence_window_agg.contracts import (
    AdServeRequest,
    PointInTimeSequence,
    SequenceWindowFeatures,
)
from realtime_ctr_feast.sequence_window_agg.pit_welford_engine import (
    aggregate_point_in_time_features,
)


class SequenceWindowAggService:
    """Fetches accepted stream history, enforces quarantine exclusion, and builds PIT features."""

    def __init__(
        self,
        intake_service: WatermarkIntakeService,
        quarantine_service: LateClickQuarantineService,
    ) -> None:
        self._intake = intake_service
        self._quarantine = quarantine_service

    def compute_request_features(
        self,
        request: AdServeRequest,
        operator_spec: OperatorVersionSpec,
        extra_candidate_events: Iterable[AdStreamEvent] = (),
        strict_raise_on_leak: bool = False,
    ) -> tuple[PointInTimeSequence, SequenceWindowFeatures]:
        """Aggregate point-in-time features for one request strictly blocking future & quarantined events."""
        lookback_start = max(0, request.request_ts_ms - operator_spec.lookback_ms)
        # Fetch from lookback_start onward without upper SQL cutoff so we explicitly
        # count and audit any future-timestamp events blocked at serving time (TRAP-42).
        persisted = self._intake.fetch_user_events(
            user_id=request.user_id,
            start_ms=lookback_start,
            end_ms=None,
        )
        merged: list[AdStreamEvent] = list(persisted)
        seen_ids = {ev.event_id for ev in merged}
        for extra in extra_candidate_events:
            if extra.user_id == request.user_id and extra.event_id not in seen_ids:
                merged.append(extra)
                seen_ids.add(extra.event_id)

        clean_events, excluded_quarantined = self._quarantine.filter_online_events(
            user_id=request.user_id,
            events=merged,
        )
        quarantined_for_user = self._quarantine.list_quarantined(user_id=request.user_id)
        excluded_count = len(excluded_quarantined) + sum(
            1
            for q in quarantined_for_user
            if lookback_start <= q.event_ts_ms < request.request_ts_ms
            and q.event_id not in excluded_quarantined
        )

        return aggregate_point_in_time_features(
            request=request,
            candidate_events=clean_events,
            spec=operator_spec,
            quarantined_excluded_count=excluded_count,
            strict_raise_on_leak=strict_raise_on_leak,
        )

    def compute_batch_features(
        self,
        requests: Iterable[AdServeRequest],
        operator_spec: OperatorVersionSpec,
        extra_candidate_events: Iterable[AdStreamEvent] = (),
        strict_raise_on_leak: bool = False,
    ) -> list[tuple[PointInTimeSequence, SequenceWindowFeatures]]:
        """Evaluate a list of CTR requests independently against the same operator version."""
        extra_tuple = tuple(extra_candidate_events)
        results: list[tuple[PointInTimeSequence, SequenceWindowFeatures]] = []
        for req in requests:
            results.append(
                self.compute_request_features(
                    request=req,
                    operator_spec=operator_spec,
                    extra_candidate_events=extra_tuple,
                    strict_raise_on_leak=strict_raise_on_leak,
                )
            )
        return results
