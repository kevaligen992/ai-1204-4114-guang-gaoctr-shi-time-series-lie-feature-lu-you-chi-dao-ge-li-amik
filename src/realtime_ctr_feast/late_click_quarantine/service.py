"""SQLite WAL service managing the late_click_quarantine isolation table."""

from __future__ import annotations

import json
import sqlite3
from typing import Iterable

from realtime_ctr_feast.core import FeastWalDatabase
from realtime_ctr_feast.event_watermark_intake.contracts import AdStreamEvent
from realtime_ctr_feast.late_click_quarantine.contracts import (
    QuarantineAuditSnapshot,
    QuarantineReason,
    QuarantinedClickRecord,
)
from realtime_ctr_feast.late_click_quarantine.quarantine_policy import (
    apply_online_isolation_filter,
    build_quarantine_record,
    summarize_quarantine_records,
)


class LateClickQuarantineService:
    """Persists and audits out-of-order delayed clicks isolated from online CTR serving."""

    def __init__(
        self,
        db: FeastWalDatabase,
        max_replay_lag_ms: int = 86_400_000,
    ) -> None:
        self._db = db
        self.max_replay_lag_ms = int(max_replay_lag_ms)

    def quarantine_events(
        self,
        late_items: Iterable[tuple[AdStreamEvent, int]],
    ) -> list[QuarantinedClickRecord]:
        """Store late events in SQLite WAL late_click_quarantine table idempotently."""
        stored: list[QuarantinedClickRecord] = []
        with self._db.transaction() as conn:
            for event, wm_at_arrival in late_items:
                existing = conn.execute(
                    "SELECT event_id FROM late_click_quarantine WHERE event_id = ?",
                    (event.event_id,),
                ).fetchone()
                if existing is not None:
                    continue
                record = build_quarantine_record(
                    event=event,
                    watermark_at_arrival_ms=wm_at_arrival,
                    max_replay_lag_ms=self.max_replay_lag_ms,
                    is_duplicate=False,
                )
                conn.execute(
                    """
                    INSERT INTO late_click_quarantine (
                        event_id, channel_id, user_id, ad_id, event_kind,
                        event_ts_ms, ingest_ts_ms, watermark_at_arrival_ms,
                        lateness_ms, quarantine_reason, decay_weight,
                        backfill_eligible, replayed_offline, payload_json
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                    """,
                    (
                        record.event_id,
                        record.channel_id,
                        record.user_id,
                        record.ad_id,
                        record.event_kind,
                        record.event_ts_ms,
                        record.ingest_ts_ms,
                        record.watermark_at_arrival_ms,
                        record.lateness_ms,
                        record.quarantine_reason.value,
                        record.decay_weight,
                        1 if record.backfill_eligible else 0,
                        0,
                        json.dumps(event.to_dict(), ensure_ascii=False, sort_keys=True),
                    ),
                )
                stored.append(record)
        return stored

    def list_quarantined(
        self,
        channel_id: str | None = None,
        user_id: str | None = None,
        only_pending_backfill: bool = False,
    ) -> list[QuarantinedClickRecord]:
        """Query quarantined events with optional channel, user, or replay filters."""
        clauses: list[str] = []
        params: list[object] = []
        if channel_id is not None:
            clauses.append("channel_id = ?")
            params.append(channel_id)
        if user_id is not None:
            clauses.append("user_id = ?")
            params.append(user_id)
        if only_pending_backfill:
            clauses.append("backfill_eligible = 1 AND replayed_offline = 0")
        where_sql = f"WHERE {' AND '.join(clauses)}" if clauses else ""
        rows = self._db.query_all(
            f"""
            SELECT event_id, channel_id, user_id, ad_id, event_kind,
                   event_ts_ms, ingest_ts_ms, watermark_at_arrival_ms,
                   lateness_ms, quarantine_reason, decay_weight,
                   backfill_eligible, replayed_offline
            FROM late_click_quarantine
            {where_sql}
            ORDER BY event_ts_ms ASC, event_id ASC
            """,
            tuple(params),
        )
        return [self._row_to_record(r) for r in rows]

    def get_quarantined_event_ids(self, user_id: str | None = None) -> set[str]:
        """Return set of quarantined event IDs for online serving isolation checks."""
        if user_id is not None:
            rows = self._db.query_all(
                "SELECT event_id FROM late_click_quarantine WHERE user_id = ?",
                (user_id,),
            )
        else:
            rows = self._db.query_all("SELECT event_id FROM late_click_quarantine")
        return {str(r["event_id"]) for r in rows}

    def filter_online_events(
        self,
        user_id: str,
        events: Iterable[AdStreamEvent],
    ) -> tuple[list[AdStreamEvent], list[str]]:
        """Remove any event present in the quarantine table from online sequence inputs."""
        quarantined_ids = self.get_quarantined_event_ids(user_id=user_id)
        return apply_online_isolation_filter(events, quarantined_ids)

    def mark_offline_replayed(self, event_ids: Iterable[str]) -> int:
        """Mark eligible quarantined clicks as replayed by an offline training backfill job."""
        ids = [str(eid) for eid in event_ids]
        if not ids:
            return 0
        updated = 0
        with self._db.transaction() as conn:
            for eid in ids:
                cur = conn.execute(
                    """
                    UPDATE late_click_quarantine
                    SET replayed_offline = 1
                    WHERE event_id = ? AND backfill_eligible = 1 AND replayed_offline = 0
                    """,
                    (eid,),
                )
                updated += cur.rowcount
        return updated

    def get_audit_snapshot(self) -> QuarantineAuditSnapshot:
        """Build an aggregated quarantine audit summary for lineage propagation."""
        records = self.list_quarantined()
        (
            total,
            pending,
            replayed,
            expired,
            max_lateness,
            by_channel,
            by_reason,
        ) = summarize_quarantine_records(records)
        return QuarantineAuditSnapshot(
            total_quarantined=total,
            pending_backfill_count=pending,
            replayed_count=replayed,
            expired_drop_count=expired,
            max_lateness_ms=max_lateness,
            by_channel=by_channel,
            by_reason=by_reason,
        )

    @staticmethod
    def _row_to_record(row: sqlite3.Row) -> QuarantinedClickRecord:
        return QuarantinedClickRecord(
            event_id=str(row["event_id"]),
            channel_id=str(row["channel_id"]),
            user_id=str(row["user_id"]),
            ad_id=str(row["ad_id"]),
            event_kind=str(row["event_kind"]),
            event_ts_ms=int(row["event_ts_ms"]),
            ingest_ts_ms=int(row["ingest_ts_ms"]),
            watermark_at_arrival_ms=int(row["watermark_at_arrival_ms"]),
            lateness_ms=int(row["lateness_ms"]),
            quarantine_reason=QuarantineReason(str(row["quarantine_reason"])),
            decay_weight=float(row["decay_weight"]),
            backfill_eligible=bool(row["backfill_eligible"]),
            replayed_offline=bool(row["replayed_offline"]),
        )
