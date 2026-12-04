"""Contracts for real-time ad stream event intake, monotonic watermarks, and half-open buckets."""

from __future__ import annotations

from dataclasses import dataclass, field
from enum import Enum
from typing import Any

from realtime_ctr_feast.core import FeastError


class EventKind(str, Enum):
    """Supported ad behavioral telemetry event kinds."""

    IMPRESSION = "impression"
    CLICK = "click"
    CONVERSION = "conversion"


@dataclass(frozen=True)
class WindowBucketSpec:
    """Half-open time-window bucket [start_ms, end_ms)."""

    start_ms: int
    end_ms: int

    def __post_init__(self) -> None:
        if self.end_ms <= self.start_ms:
            raise FeastError(
                f"Invalid half-open bucket [{self.start_ms}, {self.end_ms}): end must exceed start"
            )

    def contains(self, ts_ms: int) -> bool:
        return self.start_ms <= ts_ms < self.end_ms

    def to_dict(self) -> dict[str, int]:
        return {"start_ms": self.start_ms, "end_ms": self.end_ms}


@dataclass(frozen=True)
class AdStreamEvent:
    """Single ad telemetry event entering the online feature ingestion pipeline."""

    event_id: str
    channel_id: str
    user_id: str
    ad_id: str
    campaign_id: str
    advertiser_id: str
    category_id: str
    event_kind: EventKind
    event_ts_ms: int
    ingest_ts_ms: int
    dwell_ms: float = 0.0
    bid_cpm: float = 0.0

    def __post_init__(self) -> None:
        if not self.event_id.strip():
            raise FeastError("event_id must be non-empty")
        if not self.channel_id.strip():
            raise FeastError("channel_id must be non-empty")
        if not self.user_id.strip():
            raise FeastError("user_id must be non-empty")
        if not self.ad_id.strip():
            raise FeastError("ad_id must be non-empty")
        if self.event_ts_ms < 0 or self.ingest_ts_ms < 0:
            raise FeastError("Timestamps must be non-negative epoch milliseconds")
        if self.dwell_ms < 0.0:
            raise FeastError(f"dwell_ms cannot be negative: {self.dwell_ms}")

    @classmethod
    def from_dict(cls, raw: dict[str, Any]) -> "AdStreamEvent":
        kind_str = str(raw.get("event_kind", "impression")).strip().lower()
        try:
            kind = EventKind(kind_str)
        except ValueError as exc:
            raise FeastError(f"Unsupported event_kind: {kind_str}") from exc
        return cls(
            event_id=str(raw["event_id"]),
            channel_id=str(raw.get("channel_id", "feed_main")),
            user_id=str(raw["user_id"]),
            ad_id=str(raw["ad_id"]),
            campaign_id=str(raw.get("campaign_id", "cmp_default")),
            advertiser_id=str(raw.get("advertiser_id", "adv_default")),
            category_id=str(raw.get("category_id", "cat_general")),
            event_kind=kind,
            event_ts_ms=int(raw["event_ts_ms"]),
            ingest_ts_ms=int(raw.get("ingest_ts_ms", raw["event_ts_ms"])),
            dwell_ms=float(raw.get("dwell_ms", 0.0)),
            bid_cpm=float(raw.get("bid_cpm", 0.0)),
        )

    def to_dict(self) -> dict[str, Any]:
        return {
            "event_id": self.event_id,
            "channel_id": self.channel_id,
            "user_id": self.user_id,
            "ad_id": self.ad_id,
            "campaign_id": self.campaign_id,
            "advertiser_id": self.advertiser_id,
            "category_id": self.category_id,
            "event_kind": self.event_kind.value,
            "event_ts_ms": self.event_ts_ms,
            "ingest_ts_ms": self.ingest_ts_ms,
            "dwell_ms": self.dwell_ms,
            "bid_cpm": self.bid_cpm,
        }


@dataclass(frozen=True)
class WatermarkCheckpoint:
    """Monotonic event-time watermark state for an ingestion channel."""

    channel_id: str
    watermark_ms: int
    allowed_lateness_ms: int
    accepted_count: int
    late_count: int
    updated_at_ms: int

    @property
    def lateness_cutoff_ms(self) -> int:
        return self.watermark_ms - self.allowed_lateness_ms

    def to_dict(self) -> dict[str, Any]:
        return {
            "channel_id": self.channel_id,
            "watermark_ms": self.watermark_ms,
            "allowed_lateness_ms": self.allowed_lateness_ms,
            "lateness_cutoff_ms": self.lateness_cutoff_ms,
            "accepted_count": self.accepted_count,
            "late_count": self.late_count,
            "updated_at_ms": self.updated_at_ms,
        }


@dataclass(frozen=True)
class IntakeBatchSummary:
    """Result of ingesting a batch of ad telemetry events."""

    channel_watermarks: dict[str, int]
    accepted_events: tuple[AdStreamEvent, ...] = field(default_factory=tuple)
    late_events: tuple[tuple[AdStreamEvent, int], ...] = field(default_factory=tuple)
    duplicate_event_ids: tuple[str, ...] = field(default_factory=tuple)
    bucket_counts: dict[str, int] = field(default_factory=dict)

    def to_dict(self) -> dict[str, Any]:
        return {
            "channel_watermarks": dict(self.channel_watermarks),
            "accepted_count": len(self.accepted_events),
            "late_count": len(self.late_events),
            "duplicate_count": len(self.duplicate_event_ids),
            "bucket_counts": dict(self.bucket_counts),
        }
