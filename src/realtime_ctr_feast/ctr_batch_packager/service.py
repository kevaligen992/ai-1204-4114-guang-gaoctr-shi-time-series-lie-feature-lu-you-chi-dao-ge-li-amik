"""Service orchestrating operator routing, PIT aggregation, cold-start fill, and masked batch packing."""

from __future__ import annotations

import uuid
from typing import Iterable, Sequence

from realtime_ctr_feast.coldstart_prior_fill.service import ColdStartPriorFillService
from realtime_ctr_feast.ctr_batch_packager.contracts import (
    AssembledCtrBatch,
    CtrFeatureRow,
    ParityCheckSummary,
)
from realtime_ctr_feast.ctr_batch_packager.masked_batch_packer import (
    assemble_feature_rows_from_tensor,
    build_padded_sequence_tensor,
    check_batch_vs_single_parity,
    compute_batch_fingerprint,
)
from realtime_ctr_feast.event_watermark_intake.contracts import AdStreamEvent
from realtime_ctr_feast.operator_version_router.service import (
    OperatorVersionRouterService,
)
from realtime_ctr_feast.sequence_window_agg.contracts import AdServeRequest
from realtime_ctr_feast.sequence_window_agg.service import SequenceWindowAggService


class CtrBatchPackagerService:
    """Assembles leak-free CTR feature batches with dynamic padding masks and parity verification."""

    def __init__(
        self,
        router_service: OperatorVersionRouterService,
        sequence_service: SequenceWindowAggService,
        coldstart_service: ColdStartPriorFillService,
    ) -> None:
        self._router = router_service
        self._sequence = sequence_service
        self._coldstart = coldstart_service

    def assemble_batch(
        self,
        operator_name: str,
        requests: Sequence[AdServeRequest],
        batch_id: str | None = None,
        extra_candidate_events: Iterable[AdStreamEvent] = (),
        pad_value: float = 0.0,
        prefer_active: bool = True,
    ) -> AssembledCtrBatch:
        """Assemble a CTR feature batch under the active (or time-matched) operator version."""
        anchor_ts = requests[0].request_ts_ms if requests else None
        resolution = self._router.resolve_operator(
            operator_name=operator_name,
            request_ts_ms=anchor_ts,
            prefer_active=prefer_active,
        )
        spec = resolution.spec
        hierarchy_index = self._coldstart.load_hierarchy_index()
        extra_tuple = tuple(extra_candidate_events)

        seq_results = self._sequence.compute_batch_features(
            requests=requests,
            operator_spec=spec,
            extra_candidate_events=extra_tuple,
        )
        seq_features_list = [feat for _, feat in seq_results]
        fallback_list = [
            self._coldstart.fill_coldstart_feature(
                request=req,
                seq_features=feat,
                operator_spec=spec,
                hierarchy_index=hierarchy_index,
            )
            for req, feat in zip(requests, seq_features_list)
        ]

        padded_tensor = build_padded_sequence_tensor(
            seq_features_list=seq_features_list,
            pad_value=pad_value,
        )
        rows = assemble_feature_rows_from_tensor(
            seq_features_list=seq_features_list,
            fallback_results=fallback_list,
            tensor=padded_tensor,
        )
        fingerprint = compute_batch_fingerprint(
            operator_name=spec.operator_name,
            operator_version=spec.version_tag,
            config_hash=spec.config_hash,
            rows=rows,
        )
        resolved_batch_id = batch_id or f"ctr_batch_{uuid.uuid4().hex[:12]}"
        return AssembledCtrBatch(
            batch_id=resolved_batch_id,
            operator_name=spec.operator_name,
            operator_version=spec.version_tag,
            config_hash=spec.config_hash,
            route_cache_hit=resolution.cache_hit,
            rows=rows,
            padded_tensor=padded_tensor,
            total_future_leak_blocked=sum(r.future_leak_blocked_count for r in rows),
            total_quarantined_excluded=sum(r.quarantined_excluded_count for r in rows),
            coldstart_fallback_count=sum(1 for r in rows if r.used_fallback),
            batch_fingerprint=fingerprint,
        )

    def verify_batch_single_parity(
        self,
        operator_name: str,
        requests: Sequence[AdServeRequest],
        batch_id: str | None = None,
        extra_candidate_events: Iterable[AdStreamEvent] = (),
        pad_value: float = -999.0,
        tolerance: float = 1e-12,
        raise_on_failure: bool = True,
    ) -> tuple[AssembledCtrBatch, ParityCheckSummary]:
        """Run full batch assembly alongside per-request single assembly and assert parity (TRAP-53)."""
        extra_tuple = tuple(extra_candidate_events)
        batched = self.assemble_batch(
            operator_name=operator_name,
            requests=requests,
            batch_id=batch_id,
            extra_candidate_events=extra_tuple,
            pad_value=pad_value,
        )
        single_rows: list[CtrFeatureRow] = []
        for req in requests:
            single_batch = self.assemble_batch(
                operator_name=operator_name,
                requests=[req],
                extra_candidate_events=extra_tuple,
                pad_value=pad_value,
            )
            single_rows.append(single_batch.rows[0])

        parity = check_batch_vs_single_parity(
            batched_rows=batched.rows,
            single_rows=single_rows,
            tolerance=tolerance,
            raise_on_failure=raise_on_failure,
        )
        return batched, parity
