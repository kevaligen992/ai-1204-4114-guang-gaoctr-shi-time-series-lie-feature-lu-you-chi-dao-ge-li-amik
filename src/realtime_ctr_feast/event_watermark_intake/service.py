"""Stateful SQLite WAL service for ad stream ingestion and monotonic watermark checkpoints."""

from __future__ import annotations

import sqlite3
from typing import Iterable

from realtime_ctr_feast.core import FeastWalDatabase
from realtime_ctr_feast.event_watermark_intake.contracts import (
    AdStreamEvent,
    EventKind,
    IntakeBatchSummary,
    WatermarkCheckpoint,
    WindowBucketSpec,
)
from realtime_ctr_feast.event_watermark_intake.watermark_bucketer import (
    advance_monotonic_watermark,
    compute_dedup_key,
    compute_half_open_bucket,
    evaluate_event_lateness,
)


class WatermarkIntakeService:
    """Ingests ad impression/click streams, advances watermarks, and persists on-time events."""

    def __init__(
        self,
        db: FeastWalDatabase,
        bucket_size_ms: int = 60_000,
        allowed_lateness_ms: int = 120_000,
    ) -> None:
        self._db = db
        self.bucket_size_ms = int(bucket_size_ms)
        self.allowed_lateness_ms = int(allowed_lateness_ms)

    def get_checkpoint(self, channel_id: str) -> WatermarkCheckpoint | None:
        row = self._db.query_one(
            """
            SELECT channel_id, watermark_ms, allowed_lateness_ms,
                   accepted_count, late_count, updated_at_ms
            FROM feast_watermarks
            WHERE channel_id = ?
            """,
            (channel_id,),
        )
        if row is None:
            return None
        return WatermarkCheckpoint(
            channel_id=str(row["channel_id"]),
            watermark_ms=int(row["watermark_ms"]),
            allowed_lateness_ms=int(row["allowed_lateness_ms"]),
            accepted_count=int(row["accepted_count"]),
            late_count=int(row["late_count"]),
            updated_at_ms=int(row["updated_at_ms"]),
        )

    def list_checkpoints(self) -> dict[str, WatermarkCheckpoint]:
        rows = self._db.query_all(
            """
            SELECT channel_id, watermark_ms, allowed_lateness_ms,
                   accepted_count, late_count, updated_at_ms
            FROM feast_watermarks
            ORDER BY channel_id ASC
            """
        )
        result: dict[str, WatermarkCheckpoint] = {}
        for row in rows:
            cp = WatermarkCheckpoint(
                channel_id=str(row["channel_id"]),
                watermark_ms=int(row["watermark_ms"]),
                allowed_lateness_ms=int(row["allowed_lateness_ms"]),
                accepted_count=int(row["accepted_count"]),
                late_count=int(row["late_count"]),
                updated_at_ms=int(row["updated_at_ms"]),
            )
            result[cp.channel_id] = cp
        return result

    def set_channel_watermark(
        self,
        channel_id: str,
        watermark_ms: int,
        updated_at_ms: int | None = None,
    ) -> WatermarkCheckpoint:
        """Explicitly advance a channel's watermark floor while forbidding regressions."""
        ts_now = updated_at_ms if updated_at_ms is not None else watermark_ms
        with self._db.transaction() as conn:
            row = conn.execute(
                """
                SELECT watermark_ms, allowed_lateness_ms, accepted_count, late_count
                FROM feast_watermarks
                WHERE channel_id = ?
                """,
                (channel_id,),
            ).fetchone()
            prev_wm = int(row["watermark_ms"]) if row is not None else 0
            next_wm = advance_monotonic_watermark(
                prev_wm, watermark_ms, explicit_floor_ms=watermark_ms
            )
            acc = int(row["accepted_count"]) if row is not None else 0
            late = int(row["late_count"]) if row is not None else 0
            lateness = (
                int(row["allowed_lateness_ms"])
                if row is not None
                else self.allowed_lateness_ms
            )
            conn.execute(
                """
                INSERT INTO feast_watermarks (
                    channel_id, watermark_ms, allowed_lateness_ms,
                    accepted_count, late_count, updated_at_ms
                ) VALUES (?, ?, ?, ?, ?, ?)
                ON CONFLICT(channel_id) DO UPDATE SET
                    watermark_ms = excluded.watermark_ms,
                    updated_at_ms = excluded.updated_at_ms
                """,
                (channel_id, next_wm, lateness, acc, late, ts_now),
            )
        checkpoint = self.get_checkpoint(channel_id)
        assert checkpoint is not None
        return checkpoint

    def ingest_events(
        self,
        events: Iterable[AdStreamEvent],
        allowed_lateness_ms: int | None = None,
    ) -> IntakeBatchSummary:
        """Persist on-time ad events into SQLite WAL and separate late events for quarantine."""
        lateness_budget = (
            self.allowed_lateness_ms
            if allowed_lateness_ms is None
            else int(allowed_lateness_ms)
        )
        accepted_list: list[AdStreamEvent] = []
        late_list: list[tuple[AdStreamEvent, int]] = []
        duplicate_ids: list[str] = []
        bucket_counts: dict[str, int] = {}
        channel_wm_snapshot: dict[str, int] = {}

        with self._db.transaction() as conn:
            for event in events:
                dedup_key = compute_dedup_key(event)
                existing = conn.execute(
                    "SELECT event_id FROM ad_stream_events WHERE event_id = ? OR dedup_key = ?",
                    (event.event_id, dedup_key),
                ).fetchone()
                if existing is not None:
                    duplicate_ids.append(event.event_id)
                    continue

                wm_row = conn.execute(
                    """
                    SELECT watermark_ms, accepted_count, late_count
                    FROM feast_watermarks
                    WHERE channel_id = ?
                    """,
                    (event.channel_id,),
                ).fetchone()
                current_wm = int(wm_row["watermark_ms"]) if wm_row is not None else 0
                acc_count = int(wm_row["accepted_count"]) if wm_row is not None else 0
                late_count = int(wm_row["late_count"]) if wm_row is not None else 0

                if current_wm > 0:
                    is_late, _ = evaluate_event_lateness(
                        event.event_ts_ms, current_wm, lateness_budget
                    )
                else:
                    is_late = False

                if is_late:
                    late_count += 1
                    late_list.append((event, current_wm))
                    conn.execute(
                        """
                        UPDATE feast_watermarks
                        SET late_count = ?, updated_at_ms = ?
                        WHERE channel_id = ?
                        """,
                        (late_count, max(event.ingest_ts_ms, current_wm), event.channel_id),
                    )
                    channel_wm_snapshot[event.channel_id] = current_wm
                    continue

                next_wm = advance_monotonic_watermark(current_wm, event.event_ts_ms)
                bucket: WindowBucketSpec = compute_half_open_bucket(
                    event.event_ts_ms, self.bucket_size_ms
                )
                conn.execute(
                    """
                    INSERT INTO ad_stream_events (
                        event_id, dedup_key, channel_id, user_id, ad_id,
                        campaign_id, advertiser_id, category_id, event_kind,
                        event_ts_ms, ingest_ts_ms, dwell_ms, bid_cpm,
                        bucket_start_ms, bucket_end_ms
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                    """,
                    (
                        event.event_id,
                        dedup_key,
                        event.channel_id,
                        event.user_id,
                        event.ad_id,
                        event.campaign_id,
                        event.advertiser_id,
                        event.category_id,
                        event.event_kind.value,
                        event.event_ts_ms,
                        event.ingest_ts_ms,
                        event.dwell_ms,
                        event.bid_cpm,
                        bucket.start_ms,
                        bucket.end_ms,
                    ),
                )
                acc_count += 1
                conn.execute(
                    """
                    INSERT INTO feast_watermarks (
                        channel_id, watermark_ms, allowed_lateness_ms,
                        accepted_count, late_count, updated_at_ms
                    ) VALUES (?, ?, ?, ?, ?, ?)
                    ON CONFLICT(channel_id) DO UPDATE SET
                        watermark_ms = excluded.watermark_ms,
                        allowed_lateness_ms = excluded.allowed_lateness_ms,
                        accepted_count = excluded.accepted_count,
                        late_count = excluded.late_count,
                        updated_at_ms = excluded.updated_at_ms
                    """,
                    (
                        event.channel_id,
                        next_wm,
                        lateness_budget,
                        acc_count,
                        late_count,
                        max(event.ingest_ts_ms, next_wm),
                    ),
                )
                channel_wm_snapshot[event.channel_id] = next_wm
                accepted_list.append(event)
                bkey = f"[{bucket.start_ms},{bucket.end_ms})"
                bucket_counts[bkey] = bucket_counts.get(bkey, 0) + 1

        return IntakeBatchSummary(
            channel_watermarks=channel_wm_snapshot,
            accepted_events=tuple(accepted_list),
            late_events=tuple(late_list),
            duplicate_event_ids=tuple(duplicate_ids),
            bucket_counts=bucket_counts,
        )

    def fetch_user_events(
        self,
        user_id: str,
        start_ms: int | None = None,
        end_ms: int | None = None,
    ) -> list[AdStreamEvent]:
        """Fetch accepted events for a user in optional half-open range [start_ms, end_ms)."""
        clauses = ["user_id = ?"]
        params: list[object] = [user_id]
        if start_ms is not None:
            clauses.append("event_ts_ms >= ?")
            params.append(int(start_ms))
        if end_ms is not None:
            clauses.append("event_ts_ms < ?")
            params.append(int(end_ms))
        sql = f"""
            SELECT event_id, channel_id, user_id, ad_id, campaign_id,
                   advertiser_id, category_id, event_kind, event_ts_ms,
                   ingest_ts_ms, dwell_ms, bid_cpm
            FROM ad_stream_events
            WHERE {' AND '.join(clauses)}
            ORDER BY event_ts_ms ASC, event_id ASC
        """
        return [self._row_to_event(r) for r in self._db.query_all(sql, tuple(params))]

    def fetch_bucket_events(
        self,
        channel_id: str,
        bucket_start_ms: int,
        bucket_end_ms: int,
    ) -> list[AdStreamEvent]:
        """Query events belonging strictly to half-open window [bucket_start_ms, bucket_end_ms)."""
        rows = self._db.query_all(
            """
            SELECT event_id, channel_id, user_id, ad_id, campaign_id,
                   advertiser_id, category_id, event_kind, event_ts_ms,
                   ingest_ts_ms, dwell_ms, bid_cpm
            FROM ad_stream_events
            WHERE channel_id = ? AND event_ts_ms >= ? AND event_ts_ms < ?
            ORDER BY event_ts_ms ASC, event_id ASC
            """,
            (channel_id, int(bucket_start_ms), int(bucket_end_ms)),
        )
        return [self._row_to_event(r) for r in rows]

    @staticmethod
    def _row_to_event(row: sqlite3.Row) -> AdStreamEvent:
        return AdStreamEvent(
            event_id=str(row["event_id"]),
            channel_id=str(row["channel_id"]),
            user_id=str(row["user_id"]),
            ad_id=str(row["ad_id"]),
            campaign_id=str(row["campaign_id"]),
            advertiser_id=str(row["advertiser_id"]),
            category_id=str(row["category_id"]),
            event_kind=EventKind(str(row["event_kind"])),
            event_ts_ms=int(row["event_ts_ms"]),
            ingest_ts_ms=int(row["ingest_ts_ms"]),
            dwell_ms=float(row["dwell_ms"]),
            bid_cpm=float(row["bid_cpm"]),
        )
