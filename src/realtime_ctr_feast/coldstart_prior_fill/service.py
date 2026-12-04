"""SQLite WAL service managing hierarchical CTR priors and cold-start fallback estimation."""

from __future__ import annotations

import json
import sqlite3
import time
import uuid
from typing import Iterable, Sequence

from realtime_ctr_feast.coldstart_prior_fill.contracts import (
    ColdStartFallbackResult,
    CtrCalibrationReport,
    PriorContribution,
    PriorHierarchyNode,
    WithdrawalAffectedNode,
    WithdrawalRecord,
    WithdrawalScopePolicy,
    WithdrawalStatus,
)
from realtime_ctr_feast.coldstart_prior_fill.hierarchical_bayes import (
    compute_coldstart_fallback,
    evaluate_ctr_calibration_safe,
)
from realtime_ctr_feast.coldstart_prior_fill.withdrawal_recalc import (
    plan_advertiser_withdrawal,
)
from realtime_ctr_feast.core import FeastWalDatabase, WithdrawalError
from realtime_ctr_feast.operator_version_router.contracts import OperatorVersionSpec
from realtime_ctr_feast.sequence_window_agg.contracts import (
    AdServeRequest,
    SequenceWindowFeatures,
)


class ColdStartPriorFillService:
    """Persists hierarchical CTR prior counts and fills cold-start fallback features."""

    def __init__(
        self,
        db: FeastWalDatabase,
        global_prior_ctr: float = 0.032,
        global_prior_strength: float = 50.0,
        coldstart_min_impressions: int = 15,
    ) -> None:
        self._db = db
        self.global_prior_ctr = float(global_prior_ctr)
        self.global_prior_strength = float(global_prior_strength)
        self.coldstart_min_impressions = int(coldstart_min_impressions)

    def upsert_priors(self, nodes: Iterable[PriorHierarchyNode]) -> int:
        """Insert or update hierarchical entity prior impression/click counts."""
        count = 0
        with self._db.transaction() as conn:
            for node in nodes:
                conn.execute(
                    """
                    INSERT INTO ctr_prior_hierarchy (
                        entity_level, entity_id, parent_level, parent_id,
                        impressions, clicks, updated_ts_ms, retired
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?)
                    ON CONFLICT(entity_level, entity_id) DO UPDATE SET
                        parent_level = excluded.parent_level,
                        parent_id = excluded.parent_id,
                        impressions = excluded.impressions,
                        clicks = excluded.clicks,
                        updated_ts_ms = excluded.updated_ts_ms,
                        retired = excluded.retired
                    """,
                    (
                        node.entity_level,
                        node.entity_id,
                        node.parent_level,
                        node.parent_id,
                        node.impressions,
                        node.clicks,
                        node.updated_ts_ms,
                        1 if node.retired else 0,
                    ),
                )
                count += 1
        return count

    def list_priors(self, entity_level: str | None = None) -> list[PriorHierarchyNode]:
        if entity_level is not None:
            rows = self._db.query_all(
                """
                SELECT entity_level, entity_id, parent_level, parent_id,
                       impressions, clicks, updated_ts_ms, retired
                FROM ctr_prior_hierarchy
                WHERE entity_level = ?
                ORDER BY entity_id ASC
                """,
                (entity_level,),
            )
        else:
            rows = self._db.query_all(
                """
                SELECT entity_level, entity_id, parent_level, parent_id,
                       impressions, clicks, updated_ts_ms, retired
                FROM ctr_prior_hierarchy
                ORDER BY entity_level ASC, entity_id ASC
                """
            )
        return [self._row_to_node(r) for r in rows]

    def load_hierarchy_index(self) -> dict[tuple[str, str], PriorHierarchyNode]:
        return {
            (node.entity_level, node.entity_id): node
            for node in self.list_priors()
        }

    # ------------------------------------------------------------------
    # Per-advertiser contribution ledger backing withdrawal recalculation
    # ------------------------------------------------------------------
    def upsert_contributions(self, contributions: Iterable[PriorContribution]) -> int:
        """Insert or update per-advertiser slices backing aggregated prior nodes."""
        count = 0
        with self._db.transaction() as conn:
            for contrib in contributions:
                conn.execute(
                    """
                    INSERT INTO ctr_prior_contributions (
                        entity_level, entity_id, advertiser_id,
                        impressions, clicks, updated_ts_ms
                    ) VALUES (?, ?, ?, ?, ?, ?)
                    ON CONFLICT(entity_level, entity_id, advertiser_id) DO UPDATE SET
                        impressions = excluded.impressions,
                        clicks = excluded.clicks,
                        updated_ts_ms = excluded.updated_ts_ms
                    """,
                    (
                        contrib.entity_level,
                        contrib.entity_id,
                        contrib.advertiser_id,
                        contrib.impressions,
                        contrib.clicks,
                        contrib.updated_ts_ms,
                    ),
                )
                count += 1
        return count

    def list_contributions(
        self, advertiser_id: str | None = None
    ) -> list[PriorContribution]:
        if advertiser_id is not None:
            rows = self._db.query_all(
                """
                SELECT entity_level, entity_id, advertiser_id,
                       impressions, clicks, updated_ts_ms
                FROM ctr_prior_contributions
                WHERE advertiser_id = ?
                ORDER BY entity_level ASC, entity_id ASC
                """,
                (advertiser_id,),
            )
        else:
            rows = self._db.query_all(
                """
                SELECT entity_level, entity_id, advertiser_id,
                       impressions, clicks, updated_ts_ms
                FROM ctr_prior_contributions
                ORDER BY entity_level ASC, entity_id ASC, advertiser_id ASC
                """
            )
        return [self._row_to_contribution(r) for r in rows]

    # ------------------------------------------------------------------
    # Advertiser withdrawal: two-phase recalculation with scope adjudication
    # ------------------------------------------------------------------
    def begin_withdrawal(
        self,
        advertiser_id: str,
        scope_policy: WithdrawalScopePolicy = WithdrawalScopePolicy.SCOPED,
        withdrawal_id: str | None = None,
        requested_at_ms: int | None = None,
    ) -> WithdrawalRecord:
        """Stage a withdrawal recalculation in PENDING state without touching priors.

        A pending withdrawal blocks joint batch publication until it is either
        completed or rolled back, so an unfinished recalculation can never be
        emitted as an effective batch result.
        """
        wid = withdrawal_id or f"wd_{uuid.uuid4().hex[:12]}"
        if self.get_withdrawal(wid) is not None:
            raise WithdrawalError(f"withdrawal_id already exists: {wid}")
        blocked = self.list_withdrawals(
            advertiser_id=advertiser_id, status=WithdrawalStatus.PENDING
        )
        if blocked:
            raise WithdrawalError(
                f"advertiser '{advertiser_id}' already has a pending withdrawal "
                f"{blocked[0].withdrawal_id}; complete or roll it back first"
            )
        ts_ms = (
            int(requested_at_ms) if requested_at_ms is not None else int(time.time() * 1000)
        )
        # Validate adjudicability up-front so an impossible withdrawal fails early.
        plan_advertiser_withdrawal(
            advertiser_id=advertiser_id,
            hierarchy_nodes=self.list_priors(),
            contributions=self.list_contributions(),
            scope_policy=scope_policy,
        )
        record = WithdrawalRecord(
            withdrawal_id=wid,
            advertiser_id=advertiser_id,
            scope_policy=scope_policy,
            status=WithdrawalStatus.PENDING,
            affected_nodes=(),
            retired_node_keys=(),
            shared_preserved_node_keys=(),
            revoked_impressions=0,
            revoked_clicks=0,
            requested_at_ms=ts_ms,
            completed_at_ms=0,
        )
        with self._db.transaction() as conn:
            self._insert_withdrawal_row(conn, record)
        return record

    def complete_withdrawal(
        self,
        withdrawal_id: str,
        completed_at_ms: int | None = None,
    ) -> WithdrawalRecord:
        """Apply the adjudicated recalculation plan atomically and mark COMPLETED."""
        staged = self.get_withdrawal(withdrawal_id)
        if staged is None:
            raise WithdrawalError(f"unknown withdrawal_id: {withdrawal_id}")
        if staged.status is not WithdrawalStatus.PENDING:
            raise WithdrawalError(
                f"withdrawal {withdrawal_id} is {staged.status.value}, not pending"
            )

        ts_ms = (
            int(completed_at_ms)
            if completed_at_ms is not None
            else int(time.time() * 1000)
        )
        with self._db.transaction() as conn:
            # Re-read inside the write transaction for a consistent recalculation view.
            node_rows = conn.execute(
                """
                SELECT entity_level, entity_id, parent_level, parent_id,
                       impressions, clicks, updated_ts_ms, retired
                FROM ctr_prior_hierarchy
                """
            ).fetchall()
            nodes = [self._row_to_node(r) for r in node_rows]
            contrib_rows = conn.execute(
                """
                SELECT entity_level, entity_id, advertiser_id,
                       impressions, clicks, updated_ts_ms
                FROM ctr_prior_contributions
                """
            ).fetchall()
            contribs = [self._row_to_contribution(r) for r in contrib_rows]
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

            # The withdrawn advertiser's ledger slices no longer back any live prior.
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
            self._upsert_withdrawal_row(conn, completed)
        return completed

    def rollback_withdrawal(
        self,
        withdrawal_id: str,
        rolled_back_at_ms: int | None = None,
    ) -> WithdrawalRecord:
        """Cancel a pending withdrawal; no prior state was modified while pending."""
        staged = self.get_withdrawal(withdrawal_id)
        if staged is None:
            raise WithdrawalError(f"unknown withdrawal_id: {withdrawal_id}")
        if staged.status is not WithdrawalStatus.PENDING:
            raise WithdrawalError(
                f"only pending withdrawals can roll back, got {staged.status.value}"
            )
        ts_ms = (
            int(rolled_back_at_ms)
            if rolled_back_at_ms is not None
            else int(time.time() * 1000)
        )
        rolled = WithdrawalRecord(
            withdrawal_id=staged.withdrawal_id,
            advertiser_id=staged.advertiser_id,
            scope_policy=staged.scope_policy,
            status=WithdrawalStatus.ROLLED_BACK,
            affected_nodes=(),
            retired_node_keys=(),
            shared_preserved_node_keys=(),
            revoked_impressions=0,
            revoked_clicks=0,
            requested_at_ms=staged.requested_at_ms,
            completed_at_ms=ts_ms,
        )
        with self._db.transaction() as conn:
            self._upsert_withdrawal_row(conn, rolled)
        return rolled

    def withdraw_advertiser(
        self,
        advertiser_id: str,
        scope_policy: WithdrawalScopePolicy = WithdrawalScopePolicy.SCOPED,
        withdrawal_id: str | None = None,
        requested_at_ms: int | None = None,
        completed_at_ms: int | None = None,
    ) -> WithdrawalRecord:
        """Convenience one-shot begin + complete recalculation flow."""
        staged = self.begin_withdrawal(
            advertiser_id=advertiser_id,
            scope_policy=scope_policy,
            withdrawal_id=withdrawal_id,
            requested_at_ms=requested_at_ms,
        )
        return self.complete_withdrawal(
            withdrawal_id=staged.withdrawal_id,
            completed_at_ms=completed_at_ms,
        )

    def get_withdrawal(self, withdrawal_id: str) -> WithdrawalRecord | None:
        row = self._db.query_one(
            "SELECT * FROM advertiser_withdrawals WHERE withdrawal_id = ?",
            (withdrawal_id,),
        )
        return self._row_to_withdrawal(row) if row is not None else None

    def list_withdrawals(
        self,
        advertiser_id: str | None = None,
        status: WithdrawalStatus | None = None,
    ) -> list[WithdrawalRecord]:
        sql = "SELECT * FROM advertiser_withdrawals WHERE 1 = 1"
        params: list[object] = []
        if advertiser_id is not None:
            sql += " AND advertiser_id = ?"
            params.append(advertiser_id)
        if status is not None:
            sql += " AND status = ?"
            params.append(status.value)
        sql += " ORDER BY requested_at_ms ASC, withdrawal_id ASC"
        rows = self._db.query_all(sql, tuple(params))
        return [self._row_to_withdrawal(r) for r in rows]

    def has_pending_withdrawal(self, advertiser_id: str | None = None) -> bool:
        """Return True when one or more withdrawals are unfinished (PENDING)."""
        return bool(
            self.list_withdrawals(
                advertiser_id=advertiser_id, status=WithdrawalStatus.PENDING
            )
        )

    def withdrawn_advertiser_ids(self) -> frozenset[str]:
        rows = self._db.query_all(
            "SELECT DISTINCT advertiser_id FROM advertiser_withdrawals WHERE status = ?",
            (WithdrawalStatus.COMPLETED.value,),
        )
        return frozenset(str(r["advertiser_id"]) for r in rows)

    def fill_coldstart_feature(
        self,
        request: AdServeRequest,
        seq_features: SequenceWindowFeatures,
        operator_spec: OperatorVersionSpec,
        hierarchy_index: dict[tuple[str, str], PriorHierarchyNode] | None = None,
    ) -> ColdStartFallbackResult:
        """Compute Bayesian smoothed CTR and cold-start fallback flag for a single request."""
        index = hierarchy_index if hierarchy_index is not None else self.load_hierarchy_index()
        return compute_coldstart_fallback(
            request_id=request.request_id,
            ad_id=request.ad_id,
            campaign_id=request.campaign_id,
            advertiser_id=request.advertiser_id,
            category_id=request.category_id,
            online_impressions=seq_features.impression_count,
            online_clicks=seq_features.click_count,
            hierarchy_index=index,
            global_prior_ctr=self.global_prior_ctr,
            global_prior_strength=self.global_prior_strength,
            prior_strength_m=operator_spec.prior_strength_m,
            coldstart_min_impressions=self.coldstart_min_impressions,
        )

    def evaluate_slice_calibration(
        self,
        predicted_ctrs: Sequence[float],
        labels: Sequence[int],
    ) -> CtrCalibrationReport:
        """Run zero-positive safe CTR calibration evaluation."""
        return evaluate_ctr_calibration_safe(predicted_ctrs=predicted_ctrs, labels=labels)

    # ------------------------------------------------------------------
    # Row mappers and internal persistence helpers
    # ------------------------------------------------------------------
    @staticmethod
    def _row_to_node(row: sqlite3.Row) -> PriorHierarchyNode:
        cols = row.keys()
        return PriorHierarchyNode(
            entity_level=str(row["entity_level"]),
            entity_id=str(row["entity_id"]),
            parent_level=str(row["parent_level"]),
            parent_id=str(row["parent_id"]),
            impressions=int(row["impressions"]),
            clicks=int(row["clicks"]),
            updated_ts_ms=int(row["updated_ts_ms"]),
            retired=bool(row["retired"]) if "retired" in cols else False,
        )

    @staticmethod
    def _row_to_contribution(row: sqlite3.Row) -> PriorContribution:
        return PriorContribution(
            entity_level=str(row["entity_level"]),
            entity_id=str(row["entity_id"]),
            advertiser_id=str(row["advertiser_id"]),
            impressions=int(row["impressions"]),
            clicks=int(row["clicks"]),
            updated_ts_ms=int(row["updated_ts_ms"]),
        )

    @staticmethod
    def _row_to_withdrawal(row: sqlite3.Row | None) -> WithdrawalRecord | None:
        if row is None:
            return None
        affected_raw = json.loads(str(row["affected_nodes_json"]))
        return WithdrawalRecord(
            withdrawal_id=str(row["withdrawal_id"]),
            advertiser_id=str(row["advertiser_id"]),
            scope_policy=WithdrawalScopePolicy(str(row["scope_policy"])),
            status=WithdrawalStatus(str(row["status"])),
            affected_nodes=tuple(
                WithdrawalAffectedNode(
                    entity_level=str(item["entity_level"]),
                    entity_id=str(item["entity_id"]),
                    action=str(item["action"]),
                    policy=str(item["policy"]),
                    before_impressions=int(item["before_impressions"]),
                    before_clicks=int(item["before_clicks"]),
                    after_impressions=int(item["after_impressions"]),
                    after_clicks=int(item["after_clicks"]),
                    sole_contributor=bool(item["sole_contributor"]),
                )
                for item in affected_raw
            ),
            retired_node_keys=tuple(
                str(x) for x in json.loads(str(row["retired_node_keys_json"]))
            ),
            shared_preserved_node_keys=tuple(
                str(x)
                for x in json.loads(str(row["shared_preserved_node_keys_json"]))
            ),
            revoked_impressions=int(row["revoked_impressions"]),
            revoked_clicks=int(row["revoked_clicks"]),
            requested_at_ms=int(row["requested_at_ms"]),
            completed_at_ms=int(row["completed_at_ms"]),
        )

    @staticmethod
    def _insert_withdrawal_row(
        conn: sqlite3.Connection, record: WithdrawalRecord
    ) -> None:
        conn.execute(
            """
            INSERT INTO advertiser_withdrawals (
                withdrawal_id, advertiser_id, scope_policy, status,
                affected_nodes_json, retired_node_keys_json,
                shared_preserved_node_keys_json, revoked_impressions,
                revoked_clicks, requested_at_ms, completed_at_ms
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            (
                record.withdrawal_id,
                record.advertiser_id,
                record.scope_policy.value,
                record.status.value,
                json.dumps([n.to_dict() for n in record.affected_nodes], sort_keys=True),
                json.dumps(list(record.retired_node_keys), sort_keys=True),
                json.dumps(list(record.shared_preserved_node_keys), sort_keys=True),
                record.revoked_impressions,
                record.revoked_clicks,
                record.requested_at_ms,
                record.completed_at_ms,
            ),
        )

    def _upsert_withdrawal_row(
        self,
        conn: sqlite3.Connection,
        record: WithdrawalRecord,
    ) -> None:
        conn.execute(
            """
            UPDATE advertiser_withdrawals
            SET scope_policy = ?, status = ?, affected_nodes_json = ?,
                retired_node_keys_json = ?, shared_preserved_node_keys_json = ?,
                revoked_impressions = ?, revoked_clicks = ?,
                requested_at_ms = ?, completed_at_ms = ?
            WHERE withdrawal_id = ?
            """,
            (
                record.scope_policy.value,
                record.status.value,
                json.dumps([n.to_dict() for n in record.affected_nodes], sort_keys=True),
                json.dumps(list(record.retired_node_keys), sort_keys=True),
                json.dumps(list(record.shared_preserved_node_keys), sort_keys=True),
                record.revoked_impressions,
                record.revoked_clicks,
                record.requested_at_ms,
                record.completed_at_ms,
                record.withdrawal_id,
            ),
        )
