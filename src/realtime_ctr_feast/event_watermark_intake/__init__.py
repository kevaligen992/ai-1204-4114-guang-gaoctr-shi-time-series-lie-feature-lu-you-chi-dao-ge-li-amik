"""Module M1: Ad impression/click stream intake with monotonic watermarks and half-open window bucketing."""

from realtime_ctr_feast.event_watermark_intake.contracts import (
    AdStreamEvent,
    EventKind,
    IntakeBatchSummary,
    WatermarkCheckpoint,
    WindowBucketSpec,
)
from realtime_ctr_feast.event_watermark_intake.service import WatermarkIntakeService

__all__ = [
    "AdStreamEvent",
    "EventKind",
    "IntakeBatchSummary",
    "WatermarkCheckpoint",
    "WatermarkIntakeService",
    "WindowBucketSpec",
]
