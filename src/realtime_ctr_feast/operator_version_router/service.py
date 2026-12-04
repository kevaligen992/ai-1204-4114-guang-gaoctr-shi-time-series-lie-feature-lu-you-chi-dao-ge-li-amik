"""SQLite WAL service for CTR feature-operator version registry and active route switching."""

from __future__ import annotations

import json
import sqlite3
from dataclasses import replace

from realtime_ctr_feast.core import FeastWalDatabase, OperatorConflictError
from realtime_ctr_feast.operator_version_router.contracts import (
    CacheStats,
    OperatorVersionSpec,
    RouteResolution,
)
from realtime_ctr_feast.operator_version_router.version_registry import (
    ConfigHashRouteCache,
    attach_config_hash,
    validate_no_window_conflict,
)


class OperatorVersionRouterService:
    """Manages versioned CTR feature operators with conflict detection and hash-keyed cache."""

    def __init__(self, db: FeastWalDatabase) -> None:
        self._db = db
        self._cache = ConfigHashRouteCache()

    def register_version(
        self,
        spec: OperatorVersionSpec,
        activate: bool = False,
        activated_at_ms: int | None = None,
    ) -> OperatorVersionSpec:
        """Register or update an operator version after validating half-open window boundaries."""
        hashed_spec = attach_config_hash(spec)
        with self._db.transaction() as conn:
            existing_rows = conn.execute(
                """
                SELECT operator_name, version_tag, effective_from_ms, effective_to_ms,
                       params_json, config_hash, is_active, activated_at_ms
                FROM operator_versions
                WHERE operator_name = ?
                """,
                (hashed_spec.operator_name,),
            ).fetchall()
            existing_specs = [self._row_to_spec(r) for r in existing_rows]
            validate_no_window_conflict(hashed_spec, existing_specs)

            if activate:
                conn.execute(
                    "UPDATE operator_versions SET is_active = 0 WHERE operator_name = ?",
                    (hashed_spec.operator_name,),
                )

            act_ts = (
                int(activated_at_ms)
                if activated_at_ms is not None
                else hashed_spec.effective_from_ms
            )
            is_act_flag = 1 if activate else 0
            conn.execute(
                """
                INSERT INTO operator_versions (
                    operator_name, version_tag, effective_from_ms, effective_to_ms,
                    params_json, config_hash, is_active, activated_at_ms
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT(operator_name, version_tag) DO UPDATE SET
                    effective_from_ms = excluded.effective_from_ms,
                    effective_to_ms = excluded.effective_to_ms,
                    params_json = excluded.params_json,
                    config_hash = excluded.config_hash,
                    is_active = CASE WHEN excluded.is_active = 1 THEN 1 ELSE operator_versions.is_active END,
                    activated_at_ms = CASE WHEN excluded.is_active = 1 THEN excluded.activated_at_ms ELSE operator_versions.activated_at_ms END
                """,
                (
                    hashed_spec.operator_name,
                    hashed_spec.version_tag,
                    hashed_spec.effective_from_ms,
                    hashed_spec.effective_to_ms,
                    json.dumps(hashed_spec.params_dict(), sort_keys=True),
                    hashed_spec.config_hash,
                    is_act_flag,
                    act_ts if activate else 0,
                ),
            )

        self._cache.invalidate_operator(hashed_spec.operator_name)
        stored = self.get_version(hashed_spec.operator_name, hashed_spec.version_tag)
        assert stored is not None
        return stored

    def activate_version(
        self,
        operator_name: str,
        version_tag: str,
        activated_at_ms: int,
    ) -> OperatorVersionSpec:
        """Atomically switch the active version of an operator and invalidate route cache."""
        with self._db.transaction() as conn:
            target = conn.execute(
                """
                SELECT operator_name, version_tag
                FROM operator_versions
                WHERE operator_name = ? AND version_tag = ?
                """,
                (operator_name, version_tag),
            ).fetchone()
            if target is None:
                raise OperatorConflictError(
                    f"Operator version not registered: {operator_name}:{version_tag}"
                )
            conn.execute(
                "UPDATE operator_versions SET is_active = 0 WHERE operator_name = ?",
                (operator_name,),
            )
            conn.execute(
                """
                UPDATE operator_versions
                SET is_active = 1, activated_at_ms = ?
                WHERE operator_name = ? AND version_tag = ?
                """,
                (int(activated_at_ms), operator_name, version_tag),
            )
        self._cache.invalidate_operator(operator_name)
        stored = self.get_version(operator_name, version_tag)
        assert stored is not None
        return stored

    def get_version(self, operator_name: str, version_tag: str) -> OperatorVersionSpec | None:
        row = self._db.query_one(
            """
            SELECT operator_name, version_tag, effective_from_ms, effective_to_ms,
                   params_json, config_hash, is_active, activated_at_ms
            FROM operator_versions
            WHERE operator_name = ? AND version_tag = ?
            """,
            (operator_name, version_tag),
        )
        return self._row_to_spec(row) if row is not None else None

    def list_versions(self, operator_name: str | None = None) -> list[OperatorVersionSpec]:
        if operator_name is not None:
            rows = self._db.query_all(
                """
                SELECT operator_name, version_tag, effective_from_ms, effective_to_ms,
                       params_json, config_hash, is_active, activated_at_ms
                FROM operator_versions
                WHERE operator_name = ?
                ORDER BY effective_from_ms ASC, version_tag ASC
                """,
                (operator_name,),
            )
        else:
            rows = self._db.query_all(
                """
                SELECT operator_name, version_tag, effective_from_ms, effective_to_ms,
                       params_json, config_hash, is_active, activated_at_ms
                FROM operator_versions
                ORDER BY operator_name ASC, effective_from_ms ASC, version_tag ASC
                """
            )
        return [self._row_to_spec(r) for r in rows]

    def resolve_operator(
        self,
        operator_name: str,
        request_ts_ms: int | None = None,
        prefer_active: bool = True,
    ) -> RouteResolution:
        """Resolve operator version using active flag or half-open effective window lookup."""
        spec: OperatorVersionSpec | None = None
        resolved_by = "active_flag"

        if prefer_active:
            row = self._db.query_one(
                """
                SELECT operator_name, version_tag, effective_from_ms, effective_to_ms,
                       params_json, config_hash, is_active, activated_at_ms
                FROM operator_versions
                WHERE operator_name = ? AND is_active = 1
                """,
                (operator_name,),
            )
            if row is not None:
                spec = self._row_to_spec(row)

        if spec is None and request_ts_ms is not None:
            row = self._db.query_one(
                """
                SELECT operator_name, version_tag, effective_from_ms, effective_to_ms,
                       params_json, config_hash, is_active, activated_at_ms
                FROM operator_versions
                WHERE operator_name = ?
                  AND effective_from_ms <= ?
                  AND effective_to_ms > ?
                """,
                (operator_name, int(request_ts_ms), int(request_ts_ms)),
            )
            if row is not None:
                spec = self._row_to_spec(row)
                resolved_by = "effective_window"

        if spec is None:
            raise OperatorConflictError(
                f"No active or window-matched version found for operator '{operator_name}'"
            )

        compiled_spec, decay_lambda, cache_hit = self._cache.get_or_compile(spec)
        return RouteResolution(
            spec=replace(compiled_spec, is_active=spec.is_active, activated_at_ms=spec.activated_at_ms),
            cache_hit=cache_hit,
            resolved_by=resolved_by,
            compiled_decay_lambda=decay_lambda,
        )

    def cache_stats(self) -> CacheStats:
        return self._cache.stats()

    @staticmethod
    def _row_to_spec(row: sqlite3.Row) -> OperatorVersionSpec:
        params = json.loads(str(row["params_json"]))
        return OperatorVersionSpec(
            operator_name=str(row["operator_name"]),
            version_tag=str(row["version_tag"]),
            effective_from_ms=int(row["effective_from_ms"]),
            effective_to_ms=int(row["effective_to_ms"]),
            lookback_ms=int(params["lookback_ms"]),
            max_seq_len=int(params["max_seq_len"]),
            recency_half_life_ms=int(params["recency_half_life_ms"]),
            dwell_clip_z=float(params["dwell_clip_z"]),
            prior_strength_m=float(params["prior_strength_m"]),
            config_hash=str(row["config_hash"]),
            is_active=bool(row["is_active"]),
            activated_at_ms=int(row["activated_at_ms"]),
        )
