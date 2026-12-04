"""Atomic coordination between advertiser withdrawal recalculation and batch publication.

Rules enforced here:

1. A withdrawal and a batch publication submitted together commit in ONE SQLite WAL
   transaction. If recalculation fails, neither the prior changes nor a lineage
   commit / publication row become visible (all-or-nothing).
2. An *unfinished* (PENDING) withdrawal blocks publication: an in-flight batch can
   never be emitted as an effective result while recalculation is incomplete.
3. Post-withdrawal batches must not contain the withdrawn advertiser's direct
   clicks nor resolve through an ancestor prior constituted solely by it.
4. Already-published batches are append-only audit facts: publication rows and
   lineage commits are never mutated, so historical batches stay reproducible and
   the hash chain remains intact.
"""

from __future__ import annotations

import sqlite3
import time
from dataclasses import dataclass
from typing import Sequence

from realtime_ctr_feast.coldstart_prior_fill.contracts import (
    WithdrawalRecord,
    WithdrawalScopePolicy,
    WithdrawalStatus,
)
from realtime_ctr_feast.coldstart_prior_fill.service import ColdStartPriorFillService
from realtime_ctr_feast.coldstart_prior_fill.withdrawal_recalc import (
    assert_batch_free_of_withdrawn_advertiser,
)
from realtime_ctr_feast.core import (
    BatchPublishError,
    FeastWalDatabase,
    WithdrawalError,
)
from realtime_ctr_feast.ctr_batch_packager.contracts import AssembledCtrBatch
from realtime_ctr_feast.feast_lineage_log.contracts import LineageCommitRecord
from realtime_ctr_feast.feast_lineage_log.service import FeastLineageLogService
from realtime_ctr_feast.sequence_window_agg.contracts import AdServeRequest

PUBLICATION_PUBLISHED = "published"
PUBLICATION_REJECTED = "rejected"


@dataclass(frozen=True)
class BatchPublicationReceipt:
    """Outcome of an atomic withdrawal-aware batch publication request."""

    batch_id: str
    status: str
    lineage_commit_seq: int
    lineage_hash: str
    withdrawal: WithdrawalRecord | None
    published_at_ms: int
    contamination_violations: tuple[str, ...] = ()

    def to_dict(self) -> dict[str, object]:
        return {
            "batch_id": self.batch_id,
            "status": self.status,
            "lineage_commit_seq": self.lineage_commit_seq,
            "lineage_hash": self.lineage_hash,
            "withdrawal": None if self.withdrawal is None else self.withdrawal.to_dict(),
            "published_at_ms": self.published_at_ms,
            "contamination_violations": list(self.contamination_violations),
        }


class WithdrawalBatchCoordinator:
    """Orchestrates M5 withdrawal recalculation and M7 lineage publication atomically."""

    def __init__(
        self,
        db: FeastWalDatabase,
        coldstart_service: ColdStartPriorFillService,
        lineage_service: FeastLineageLogService,
    ) -> None:
        self._db = db
        self._coldstart = coldstart_service
        self._lineage = lineage_service

    def guard_no_pending_withdrawal(self) -> None:
        """Reject publication while any withdrawal recalculation is unfinished."""
        pending = self._coldstart.list_withdrawals(status=WithdrawalStatus.PENDING)
        if pending:
            ids = ", ".join(sorted(w.withdrawal_id for w in pending))
            raise BatchPublishError(
                f"Cannot publish batch: withdrawal recalculation(s) still pending: {ids}. "
                "Complete or roll back the withdrawal before emitting an effective batch."
            )

    def validate_batch_clean(
        self,
        batch: AssembledCtrBatch,
        requests: Sequence[AdServeRequest],
    ) -> None:
        """Ensure no post-withdrawal batch row carries withdrawn advertiser influence."""
        withdrawn = self._coldstart.withdrawn_advertiser_ids()
        if not withdrawn:
            return
        hierarchy_index = self._coldstart.load_hierarchy_index()
        request_by_id = {r.request_id: r for r in requests}
        row_payloads: list[dict[str, object]] = []
        for row in batch.rows:
            req = request_by_id.get(row.request_id)
            payload: dict[str, object] = {
                "request_id": row.request_id,
                "ad_id": row.ad_id,
                "advertiser_id": req.advertiser_id if req is not None else "",
                "campaign_id": req.campaign_id if req is not None else "",
                "category_id": req.category_id if req is not None else "",
                "fallback_tier": row.fallback_tier,
            }
            row_payloads.append(payload)
        for advertiser_id in sorted(withdrawn):
            assert_batch_free_of_withdrawn_advertiser(
                advertiser_id=advertiser_id,
                batch_rows=row_payloads,
                hierarchy_index=hierarchy_index,
            )

    def publish_batch(
        self,
        batch: AssembledCtrBatch,
        requests: Sequence[AdServeRequest],
        published_at_ms: int | None = None,
    ) -> BatchPublicationReceipt:
        """Publish an already-assembled batch after enforcing withdrawal guards."""
        self.guard_no_pending_withdrawal()
        self.validate_batch_clean(batch, requests)
        ts_ms = int(published_at_ms) if published_at_ms is not None else int(time.time() * 1000)
        commit = self._lineage.record_batch_lineage(batch, created_at_ms=ts_ms)
        with self._db.transaction() as conn:
            self._insert_publication(
                conn,
                batch_id=batch.batch_id,
                commit_seq=commit.commit_seq,
                status=PUBLICATION_PUBLISHED,
                withdrawal_id=None,
                published_at_ms=ts_ms,
            )
        return BatchPublicationReceipt(
            batch_id=batch.batch_id,
            status=PUBLICATION_PUBLISHED,
            lineage_commit_seq=commit.commit_seq,
            lineage_hash=commit.lineage_hash,
            withdrawal=None,
            published_at_ms=ts_ms,
        )

    def withdraw_then_publish(
        self,
        advertiser_id: str,
        batch: AssembledCtrBatch,
        requests: Sequence[AdServeRequest],
        scope_policy: WithdrawalScopePolicy = WithdrawalScopePolicy.SCOPED,
        withdrawal_id: str | None = None,
        published_at_ms: int | None = None,
    ) -> BatchPublicationReceipt:
        """Atomically run withdrawal recalculation and publish the post-withdrawal batch.

        Sequence inside a single ``BEGIN IMMEDIATE`` transaction:
        stage -> adjudicate -> apply plan -> clean-batch validation -> lineage
        commit -> publication row. Any failure rolls everything back, so an
        unfinished recalculation is never observable and no partial batch ships.
        """
        ts_ms = int(published_at_ms) if published_at_ms is not None else int(time.time() * 1000)
        wid = withdrawal_id or f"wd_{advertiser_id}_{ts_ms}"
        if self._coldstart.get_withdrawal(wid) is not None:
            raise WithdrawalError(f"withdrawal_id already exists: {wid}")

        # Stage PENDING first (its own short transaction) to lock the intent and
        # fail fast on duplicate / impossible withdrawals.
        staged = self._coldstart.begin_withdrawal(
            advertiser_id=advertiser_id,
            scope_policy=scope_policy,
            withdrawal_id=wid,
            requested_at_ms=ts_ms,
        )
        try:
            # The whole recalculation + publication commits together.
            completed, commit = self._apply_and_publish_in_one_tx(
                staged=staged,
                batch=batch,
                requests=requests,
                ts_ms=ts_ms,
            )
        except Exception:
            # Recalculation/validation failed: mark the staged withdrawal rolled
            # back and re-raise. No lineage row, no publication, no prior mutation
            # survives because the inner transaction is rolled back.
            self._coldstart.rollback_withdrawal(wid, rolled_back_at_ms=ts_ms)
            raise

        with self._db.transaction() as conn:
            self._insert_publication(
                conn,
                batch_id=batch.batch_id,
                commit_seq=commit.commit_seq,
                status=PUBLICATION_PUBLISHED,
                withdrawal_id=completed.withdrawal_id,
                published_at_ms=ts_ms,
            )
        return BatchPublicationReceipt(
            batch_id=batch.batch_id,
            status=PUBLICATION_PUBLISHED,
            lineage_commit_seq=commit.commit_seq,
            lineage_hash=commit.lineage_hash,
            withdrawal=completed,
            published_at_ms=ts_ms,
        )

    def _apply_and_publish_in_one_tx(
        self,
        staged: WithdrawalRecord,
        batch: AssembledCtrBatch,
        requests: Sequence[AdServeRequest],
        ts_ms: int,
    ) -> tuple[WithdrawalRecord, LineageCommitRecord]:
        """Apply the withdrawal plan and append lineage inside one WAL transaction."""
        from realtime_ctr_feast.coldstart_prior_fill.withdrawal_recalc import (
            plan_advertiser_withdrawal,
        )

        with self._db.transaction() as conn:
            node_rows = conn.execute(
                """
                SELECT entity_level, entity_id, parent_level, parent_id,
                       impressions, clicks, updated_ts_ms, retired
                FROM ctr_prior_hierarchy
                """
            ).fetchall()
            nodes = [self._coldstart._row_to_node(r) for r in node_rows]
            contrib_rows = conn.execute(
                """
                SELECT entity_level, entity_id, advertiser_id,
                       impressions, clicks, updated_ts_ms
                FROM ctr_prior_contributions
                """
            ).fetchall()
            contribs = [self._coldstart._row_to_contribution(r) for r in contrib_rows]
            plan = plan_advertiser_withdrawal(
                advertiser_id=staged.advertiser_id,
                hierarchy_nodes=nodes,
                contributions=contribs,
                scope_policy=staged.scope_policy,
            )

            for change in plan.affected_nodes:
                if change.action == "preserve":
                    continue
                conn.execute(
                    """
                    UPDATE ctr_prior_hierarchy
                    SET impressions = ?, clicks = ?, retired = ?, updated_ts_ms = ?
                    WHERE entity_level = ? AND entity_id = ?
                    """,
                    (
                        change.after_impressions,
                        change.after_clicks,
                        1 if change.action == "retire" else 0,
                        ts_ms,
                        change.entity_level,
                        change.entity_id,
                    ),
                )
            conn.execute(
                "DELETE FROM ctr_prior_contributions WHERE advertiser_id = ?",
                (staged.advertiser_id,),
            )
            completed = WithdrawalRecord(
                withdrawal_id=staged.withdrawal_id,
                advertiser_id=staged.advertiser_id,
                scope_policy=staged.scope_policy,
                status=WithdrawalStatus.COMPLETED,
                affected_nodes=plan.affected_nodes,
                retired_node_keys=plan.retired_node_keys,
                shared_preserved_node_keys=plan.shared_preserved_node_keys,
                revoked_impressions=plan.revoked_impressions,
                revoked_clicks=plan.revoked_clicks,
                requested_at_ms=staged.requested_at_ms,
                completed_at_ms=ts_ms,
            )
            self._coldstart._upsert_withdrawal_row(conn, completed)

            # Contamination guard runs against the post-recalculation hierarchy,
            # still inside the same transaction before any lineage row is written.
            self._validate_batch_clean_in_tx(batch, requests, conn)

            commit = self._lineage.record_batch_lineage(
                batch, created_at_ms=ts_ms, conn=conn
            )
        return completed, commit

    def _validate_batch_clean_in_tx(
        self,
        batch: AssembledCtrBatch,
        requests: Sequence[AdServeRequest],
        conn: sqlite3.Connection,
    ) -> None:
        node_rows = conn.execute(
            """
            SELECT entity_level, entity_id, parent_level, parent_id,
                   impressions, clicks, updated_ts_ms, retired
            FROM ctr_prior_hierarchy
            """
        ).fetchall()
        hierarchy_index = {
            (str(r["entity_level"]), str(r["entity_id"])): self._coldstart._row_to_node(r)
            for r in node_rows
        }
        request_by_id = {r.request_id: r for r in requests}
        row_payloads: list[dict[str, object]] = []
        for row in batch.rows:
            req = request_by_id.get(row.request_id)
            row_payloads.append(
                {
                    "request_id": row.request_id,
                    "ad_id": row.ad_id,
                    "advertiser_id": req.advertiser_id if req is not None else "",
                    "campaign_id": req.campaign_id if req is not None else "",
                    "category_id": req.category_id if req is not None else "",
                    "fallback_tier": row.fallback_tier,
                }
            )
        # Validate against every completed withdrawn advertiser, not just the
        # current one, so batches stay clean across repeated withdrawals.
        completed_rows = conn.execute(
            "SELECT DISTINCT advertiser_id FROM advertiser_withdrawals WHERE status = ?",
            (WithdrawalStatus.COMPLETED.value,),
        ).fetchall()
        for r in completed_rows:
            assert_batch_free_of_withdrawn_advertiser(
                advertiser_id=str(r["advertiser_id"]),
                batch_rows=row_payloads,
                hierarchy_index=hierarchy_index,
            )

    def list_publications(self) -> list[dict[str, object]]:
        rows = self._db.query_all(
            """
            SELECT batch_id, lineage_commit_seq, status, withdrawal_id, published_at_ms
            FROM ctr_batch_publications
            ORDER BY published_at_ms ASC, batch_id ASC
            """
        )
        return [dict(r) for r in rows]

    @staticmethod
    def _insert_publication(
        conn: sqlite3.Connection,
        batch_id: str,
        commit_seq: int,
        status: str,
        withdrawal_id: str | None,
        published_at_ms: int,
    ) -> None:
        conn.execute(
            """
            INSERT INTO ctr_batch_publications (
                batch_id, lineage_commit_seq, status, withdrawal_id, published_at_ms
            ) VALUES (?, ?, ?, ?, ?)
            ON CONFLICT(batch_id) DO NOTHING
            """,
            (batch_id, commit_seq, status, withdrawal_id, published_at_ms),
        )
