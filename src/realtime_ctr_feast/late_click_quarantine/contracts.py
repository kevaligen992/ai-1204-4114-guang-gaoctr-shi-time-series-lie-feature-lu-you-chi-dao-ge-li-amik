"""Contracts for isolating late-arriving ad click telemetry from online serving state."""

from __future__ import annotations

from dataclasses import dataclass, field
from enum import Enum
from typing import Any


class QuarantineReason(str, Enum):
    """Reason classification for quarantined out-of-order telemetry."""

    DELAYED_ATTRIBUTION_CLICK = "delayed_attribution_click"
    LATE_IMPRESSION_ECHO = "late_impression_echo"
    EXPIRED_BEYOND_REPLAY_HORIZON = "expired_beyond_replay_horizon"
    DUPLICATE_LATE_ARRIVAL = "duplicate_late_arrival"


class BackfillEligibility(str, Enum):
    """Offline training replay eligibility decision."""

    ELIGIBLE_OFFLINE_BACKFILL = "eligible_offline_backfill"
    DROP_EXPIRED = "drop_expired"


@dataclass(frozen=True)
class QuarantinedClickRecord:
    """Persisted record inside SQLite WAL late_click_quarantine table."""

    event_id: str
    channel_id: str
    user_id: str
    ad_id: str
    event_kind: str
    event_ts_ms: int
    ingest_ts_ms: int
    watermark_at_arrival_ms: int
    lateness_ms: int
    quarantine_reason: QuarantineReason
    decay_weight: float
    backfill_eligible: bool
    replayed_offline: bool = False

    def to_dict(self) -> dict[str, Any]:
        return {
            "event_id": self.event_id,
            "channel_id": self.channel_id,
            "user_id": self.user_id,
            "ad_id": self.ad_id,
            "event_kind": self.event_kind,
            "event_ts_ms": self.event_ts_ms,
            "ingest_ts_ms": self.ingest_ts_ms,
            "watermark_at_arrival_ms": self.watermark_at_arrival_ms,
            "lateness_ms": self.lateness_ms,
            "quarantine_reason": self.quarantine_reason.value,
            "decay_weight": round(self.decay_weight, 6),
            "backfill_eligible": self.backfill_eligible,
            "replayed_offline": self.replayed_offline,
        }


@dataclass(frozen=True)
class QuarantineAuditSnapshot:
    """Aggregated quarantine metrics attached to CTR feature lineage logs."""

    total_quarantined: int
    pending_backfill_count: int
    replayed_count: int
    expired_drop_count: int
    max_lateness_ms: int
    by_channel: dict[str, int] = field(default_factory=dict)
    by_reason: dict[str, int] = field(default_factory=dict)

    def to_dict(self) -> dict[str, Any]:
        return {
            "total_quarantined": self.total_quarantined,
            "pending_backfill_count": self.pending_backfill_count,
            "replayed_count": self.replayed_count,
            "expired_drop_count": self.expired_drop_count,
            "max_lateness_ms": self.max_lateness_ms,
            "by_channel": dict(self.by_channel),
            "by_reason": dict(self.by_reason),
        }
