"""SQLite WAL lineage audit service propagating watermarks, quarantine counts, and operator versions."""

from __future__ import annotations

import json
import sqlite3
import time
from pathlib import Path

from realtime_ctr_feast.core import FeastError, FeastWalDatabase, atomic_write_json
from realtime_ctr_feast.ctr_batch_packager.contracts import AssembledCtrBatch
from realtime_ctr_feast.event_watermark_intake.service import WatermarkIntakeService
from realtime_ctr_feast.feast_lineage_log.contracts import (
    AuditVerificationResult,
    LineageCommitRecord,
    LineageDiffSummary,
)
from realtime_ctr_feast.feast_lineage_log.lineage_ledger import (
    GENESIS_LINEAGE_HASH,
    build_manifest_payload,
    compute_lineage_hash,
    diff_lineage_commits,
    verify_lineage_chain,
)
from realtime_ctr_feast.late_click_quarantine.service import LateClickQuarantineService
from realtime_ctr_feast.operator_version_router.service import (
    OperatorVersionRouterService,
)


class FeastLineageLogService:
    """Persists chained lineage commits joining M1 watermarks, M2 quarantine, M3 version, and M6 batches."""

    def __init__(
        self,
        db: FeastWalDatabase,
        intake_service: WatermarkIntakeService,
        quarantine_service: LateClickQuarantineService,
        router_service: OperatorVersionRouterService,
        manifest_path: str | Path | None = None,
    ) -> None:
        self._db = db
        self._intake = intake_service
        self._quarantine = quarantine_service
        self._router = router_service
        self._manifest_path = Path(manifest_path) if manifest_path is not None else None

    def record_batch_lineage(
        self,
        batch: AssembledCtrBatch,
        created_at_ms: int | None = None,
        conn: sqlite3.Connection | None = None,
    ) -> LineageCommitRecord:
        """Capture live watermarks, quarantine summary, and operator version into a chained WAL commit.

        When ``conn`` is supplied (an already-open write transaction), the commit
        participates in that transaction so a caller can atomically bind other
        mutations (e.g. withdrawal recalculation) to the same lineage write.
        """
        checkpoints = self._intake.list_checkpoints()
        wm_snapshot = {ch: cp.watermark_ms for ch, cp in checkpoints.items()}
        quarantine_snapshot = self._quarantine.get_audit_snapshot().to_dict()
        # Confirm operator version exists in router registry for cross-module consistency
        resolved_spec = self._router.get_version(
            batch.operator_name, batch.operator_version
        )
        effective_hash = (
            resolved_spec.config_hash if resolved_spec is not None else batch.config_hash
        )
        ts_ms = int(created_at_ms) if created_at_ms is not None else int(time.time() * 1000)

        if conn is None:
            with self._db.transaction() as write_conn:
                return self._insert_lineage_commit(
                    write_conn, batch, wm_snapshot, quarantine_snapshot, effective_hash, ts_ms
                )
        return self._insert_lineage_commit(
            conn, batch, wm_snapshot, quarantine_snapshot, effective_hash, ts_ms
        )

    def _insert_lineage_commit(
        self,
        conn: sqlite3.Connection,
        batch: AssembledCtrBatch,
        wm_snapshot: dict[str, int],
        quarantine_snapshot: dict[str, object],
        effective_hash: str,
        ts_ms: int,
    ) -> LineageCommitRecord:
        head_row = conn.execute(
            """
            SELECT lineage_hash
            FROM feast_lineage_commits
            ORDER BY commit_seq DESC
            LIMIT 1
            """
        ).fetchone()
        prev_hash = (
            str(head_row["lineage_hash"])
            if head_row is not None
            else GENESIS_LINEAGE_HASH
        )
        lineage_hash = compute_lineage_hash(
            batch_id=batch.batch_id,
            operator_name=batch.operator_name,
            operator_version=batch.operator_version,
            config_hash=effective_hash,
            request_count=len(batch.rows),
            future_leak_blocked_count=batch.total_future_leak_blocked,
            quarantined_excluded_count=batch.total_quarantined_excluded,
            coldstart_fallback_count=batch.coldstart_fallback_count,
            watermarks_snapshot=wm_snapshot,
            quarantine_snapshot=quarantine_snapshot,
            batch_fingerprint=batch.batch_fingerprint,
            prev_lineage_hash=prev_hash,
        )
        cur = conn.execute(
            """
            INSERT INTO feast_lineage_commits (
                batch_id, operator_name, operator_version, config_hash,
                request_count, future_leak_blocked_count,
                quarantined_excluded_count, coldstart_fallback_count,
                watermarks_json, quarantine_snapshot_json,
                batch_fingerprint, prev_lineage_hash, lineage_hash,
                created_at_ms
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            (
                batch.batch_id,
                batch.operator_name,
                batch.operator_version,
                effective_hash,
                len(batch.rows),
                batch.total_future_leak_blocked,
                batch.total_quarantined_excluded,
                batch.coldstart_fallback_count,
                json.dumps(wm_snapshot, sort_keys=True),
                json.dumps(quarantine_snapshot, sort_keys=True),
                batch.batch_fingerprint,
                prev_hash,
                lineage_hash,
                ts_ms,
            ),
        )
        commit_seq = int(cur.lastrowid or 0)

        record = LineageCommitRecord(
            commit_seq=commit_seq,
            batch_id=batch.batch_id,
            operator_name=batch.operator_name,
            operator_version=batch.operator_version,
            config_hash=effective_hash,
            request_count=len(batch.rows),
            future_leak_blocked_count=batch.total_future_leak_blocked,
            quarantined_excluded_count=batch.total_quarantined_excluded,
            coldstart_fallback_count=batch.coldstart_fallback_count,
            watermarks_snapshot=wm_snapshot,
            quarantine_snapshot=quarantine_snapshot,
            batch_fingerprint=batch.batch_fingerprint,
            prev_lineage_hash=prev_hash,
            lineage_hash=lineage_hash,
            created_at_ms=ts_ms,
        )
        if self._manifest_path is not None:
            commits = self.list_commits()
            verification = verify_lineage_chain(commits)
            atomic_write_json(
                self._manifest_path,
                build_manifest_payload(commits, verification),
            )
        return record

    def list_commits(self, limit: int | None = None) -> list[LineageCommitRecord]:
        sql = """
            SELECT commit_seq, batch_id, operator_name, operator_version, config_hash,
                   request_count, future_leak_blocked_count,
                   quarantined_excluded_count, coldstart_fallback_count,
                   watermarks_json, quarantine_snapshot_json,
                   batch_fingerprint, prev_lineage_hash, lineage_hash,
                   created_at_ms
            FROM feast_lineage_commits
            ORDER BY commit_seq ASC
        """
        rows = self._db.query_all(sql)
        commits = [self._row_to_commit(r) for r in rows]
        if limit is not None and limit > 0:
            return commits[-limit:]
        return commits

    def get_commit_by_batch_id(self, batch_id: str) -> LineageCommitRecord | None:
        row = self._db.query_one(
            """
            SELECT commit_seq, batch_id, operator_name, operator_version, config_hash,
                   request_count, future_leak_blocked_count,
                   quarantined_excluded_count, coldstart_fallback_count,
                   watermarks_json, quarantine_snapshot_json,
                   batch_fingerprint, prev_lineage_hash, lineage_hash,
                   created_at_ms
            FROM feast_lineage_commits
            WHERE batch_id = ?
            """,
            (batch_id,),
        )
        return self._row_to_commit(row) if row is not None else None

    def diff_batches(self, from_batch_id: str, to_batch_id: str) -> LineageDiffSummary:
        first = self.get_commit_by_batch_id(from_batch_id)
        second = self.get_commit_by_batch_id(to_batch_id)
        if first is None or second is None:
            raise FeastError(
                f"Cannot diff unknown batch_id(s): {from_batch_id}, {to_batch_id}"
            )
        return diff_lineage_commits(first, second)

    def verify_audit_chain(self) -> AuditVerificationResult:
        return verify_lineage_chain(self.list_commits())

    @staticmethod
    def _row_to_commit(row: sqlite3.Row) -> LineageCommitRecord:
        return LineageCommitRecord(
            commit_seq=int(row["commit_seq"]),
            batch_id=str(row["batch_id"]),
            operator_name=str(row["operator_name"]),
            operator_version=str(row["operator_version"]),
            config_hash=str(row["config_hash"]),
            request_count=int(row["request_count"]),
            future_leak_blocked_count=int(row["future_leak_blocked_count"]),
            quarantined_excluded_count=int(row["quarantined_excluded_count"]),
            coldstart_fallback_count=int(row["coldstart_fallback_count"]),
            watermarks_snapshot=json.loads(str(row["watermarks_json"])),
            quarantine_snapshot=json.loads(str(row["quarantine_snapshot_json"])),
            batch_fingerprint=str(row["batch_fingerprint"]),
            prev_lineage_hash=str(row["prev_lineage_hash"]),
            lineage_hash=str(row["lineage_hash"]),
            created_at_ms=int(row["created_at_ms"]),
        )
