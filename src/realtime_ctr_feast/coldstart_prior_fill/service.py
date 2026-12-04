"""SQLite WAL service managing hierarchical CTR priors and cold-start fallback estimation."""

from __future__ import annotations

import sqlite3
from typing import Iterable, Sequence

from realtime_ctr_feast.coldstart_prior_fill.contracts import (
    ColdStartFallbackResult,
    CtrCalibrationReport,
    PriorHierarchyNode,
)
from realtime_ctr_feast.coldstart_prior_fill.hierarchical_bayes import (
    compute_coldstart_fallback,
    evaluate_ctr_calibration_safe,
)
from realtime_ctr_feast.core import FeastWalDatabase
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
                        impressions, clicks, updated_ts_ms
                    ) VALUES (?, ?, ?, ?, ?, ?, ?)
                    ON CONFLICT(entity_level, entity_id) DO UPDATE SET
                        parent_level = excluded.parent_level,
                        parent_id = excluded.parent_id,
                        impressions = excluded.impressions,
                        clicks = excluded.clicks,
                        updated_ts_ms = excluded.updated_ts_ms
                    """,
                    (
                        node.entity_level,
                        node.entity_id,
                        node.parent_level,
                        node.parent_id,
                        node.impressions,
                        node.clicks,
                        node.updated_ts_ms,
                    ),
                )
                count += 1
        return count

    def list_priors(self, entity_level: str | None = None) -> list[PriorHierarchyNode]:
        if entity_level is not None:
            rows = self._db.query_all(
                """
                SELECT entity_level, entity_id, parent_level, parent_id,
                       impressions, clicks, updated_ts_ms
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
                       impressions, clicks, updated_ts_ms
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

    @staticmethod
    def _row_to_node(row: sqlite3.Row) -> PriorHierarchyNode:
        return PriorHierarchyNode(
            entity_level=str(row["entity_level"]),
            entity_id=str(row["entity_id"]),
            parent_level=str(row["parent_level"]),
            parent_id=str(row["parent_id"]),
            impressions=int(row["impressions"]),
            clicks=int(row["clicks"]),
            updated_ts_ms=int(row["updated_ts_ms"]),
        )
