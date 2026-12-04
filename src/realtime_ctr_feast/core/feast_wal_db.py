"""SQLite WAL storage engine, atomic JSON manifest utilities, and domain errors for CTR Feast."""

from __future__ import annotations

import contextlib
import json
import os
import sqlite3
import tempfile
import threading
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Iterator


class FeastError(Exception):
    """Base exception for realtime CTR feature serving errors."""


class WatermarkRegressionError(FeastError):
    """Raised when a channel watermark update violates monotonicity invariants."""


class OperatorConflictError(FeastError):
    """Raised when feature operator versions have overlapping effective windows or invalid bounds."""


class TemporalLeakError(FeastError):
    """Raised when strict point-in-time validation detects illegal future event admission."""


class ColdStartPriorError(FeastError):
    """Raised when hierarchical Bayesian prior parameters are malformed."""


class BatchParityError(FeastError):
    """Raised when batched masked feature outputs diverge from single-request evaluation."""


class WithdrawalError(FeastError):
    """Raised when an advertiser withdrawal request is malformed or violates recalculation guards."""


class BatchPublishError(FeastError):
    """Raised when a batch cannot be atomically published alongside a pending withdrawal recalculation."""


@dataclass(frozen=True)
class FeastConfig:
    """Immutable runtime settings loaded from configs/ctr_feast.json."""

    service_name: str = "realtime_ctr_feast"
    window_bucket_ms: int = 60_000
    default_allowed_lateness_ms: int = 120_000
    max_quarantine_replay_lag_ms: int = 86_400_000
    global_prior_ctr: float = 0.032
    global_prior_strength: float = 50.0
    coldstart_min_impressions: int = 15
    lineage_manifest_filename: str = "feast_lineage_manifest.json"
    default_operator: dict[str, Any] | None = None

    @classmethod
    def from_dict(cls, payload: dict[str, Any]) -> "FeastConfig":
        window_ms = int(payload.get("window_bucket_ms", 60_000))
        if window_ms <= 0:
            raise FeastError(f"window_bucket_ms must be positive, got {window_ms}")
        lateness_ms = int(payload.get("default_allowed_lateness_ms", 120_000))
        if lateness_ms < 0:
            raise FeastError(f"default_allowed_lateness_ms must be >= 0, got {lateness_ms}")
        prior_ctr = float(payload.get("global_prior_ctr", 0.032))
        if not (0.0 < prior_ctr < 1.0):
            raise ColdStartPriorError(f"global_prior_ctr must be in (0, 1), got {prior_ctr}")
        prior_strength = float(payload.get("global_prior_strength", 50.0))
        if prior_strength <= 0.0:
            raise ColdStartPriorError(
                f"global_prior_strength must be > 0, got {prior_strength}"
            )
        return cls(
            service_name=str(payload.get("service_name", "realtime_ctr_feast")),
            window_bucket_ms=window_ms,
            default_allowed_lateness_ms=lateness_ms,
            max_quarantine_replay_lag_ms=int(
                payload.get("max_quarantine_replay_lag_ms", 86_400_000)
            ),
            global_prior_ctr=prior_ctr,
            global_prior_strength=prior_strength,
            coldstart_min_impressions=int(payload.get("coldstart_min_impressions", 15)),
            lineage_manifest_filename=str(
                payload.get("lineage_manifest_filename", "feast_lineage_manifest.json")
            ),
            default_operator=dict(payload["default_operator"])
            if isinstance(payload.get("default_operator"), dict)
            else None,
        )


def read_json_file(path: str | Path) -> dict[str, Any]:
    """Read and parse a UTF-8 JSON object file."""
    file_path = Path(path)
    with file_path.open("r", encoding="utf-8") as handle:
        data = json.load(handle)
    if not isinstance(data, dict):
        raise FeastError(f"Expected JSON object in {file_path}, got {type(data).__name__}")
    return data


def atomic_write_json(path: str | Path, payload: dict[str, Any]) -> Path:
    """Atomically write JSON via temp file + fsync + os.replace."""
    target = Path(path)
    target.parent.mkdir(parents=True, exist_ok=True)
    serialized = json.dumps(payload, ensure_ascii=False, indent=2, sort_keys=True) + "\n"
    fd, tmp_name = tempfile.mkstemp(prefix=".tmp_feast_", suffix=".json", dir=str(target.parent))
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as handle:
            handle.write(serialized)
            handle.flush()
            os.fsync(handle.fileno())
        os.replace(tmp_name, target)
    except Exception:
        if os.path.exists(tmp_name):
            os.unlink(tmp_name)
        raise
    return target


def load_feast_config(config_path: str | Path | None = None) -> FeastConfig:
    """Load runtime config from explicit path, environment variable, or repo default."""
    candidate = config_path or os.environ.get("FEAST_CONFIG_PATH")
    if candidate:
        path = Path(candidate)
        if path.is_file():
            return FeastConfig.from_dict(read_json_file(path))
    default_path = Path(__file__).resolve().parents[3] / "configs" / "ctr_feast.json"
    if default_path.is_file():
        return FeastConfig.from_dict(read_json_file(default_path))
    return FeastConfig()


SCHEMA_DDL = """
CREATE TABLE IF NOT EXISTS feast_watermarks (
    channel_id TEXT PRIMARY KEY,
    watermark_ms INTEGER NOT NULL,
    allowed_lateness_ms INTEGER NOT NULL,
    accepted_count INTEGER NOT NULL DEFAULT 0,
    late_count INTEGER NOT NULL DEFAULT 0,
    updated_at_ms INTEGER NOT NULL
);

CREATE TABLE IF NOT EXISTS ad_stream_events (
    event_id TEXT PRIMARY KEY,
    dedup_key TEXT NOT NULL UNIQUE,
    channel_id TEXT NOT NULL,
    user_id TEXT NOT NULL,
    ad_id TEXT NOT NULL,
    campaign_id TEXT NOT NULL,
    advertiser_id TEXT NOT NULL,
    category_id TEXT NOT NULL,
    event_kind TEXT NOT NULL,
    event_ts_ms INTEGER NOT NULL,
    ingest_ts_ms INTEGER NOT NULL,
    dwell_ms REAL NOT NULL,
    bid_cpm REAL NOT NULL,
    bucket_start_ms INTEGER NOT NULL,
    bucket_end_ms INTEGER NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_ad_stream_user_ts
    ON ad_stream_events (user_id, event_ts_ms);
CREATE INDEX IF NOT EXISTS idx_ad_stream_bucket
    ON ad_stream_events (channel_id, bucket_start_ms, bucket_end_ms);

CREATE TABLE IF NOT EXISTS late_click_quarantine (
    event_id TEXT PRIMARY KEY,
    channel_id TEXT NOT NULL,
    user_id TEXT NOT NULL,
    ad_id TEXT NOT NULL,
    event_kind TEXT NOT NULL,
    event_ts_ms INTEGER NOT NULL,
    ingest_ts_ms INTEGER NOT NULL,
    watermark_at_arrival_ms INTEGER NOT NULL,
    lateness_ms INTEGER NOT NULL,
    quarantine_reason TEXT NOT NULL,
    decay_weight REAL NOT NULL,
    backfill_eligible INTEGER NOT NULL,
    replayed_offline INTEGER NOT NULL DEFAULT 0,
    payload_json TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_quarantine_channel_user
    ON late_click_quarantine (channel_id, user_id, event_ts_ms);

CREATE TABLE IF NOT EXISTS operator_versions (
    operator_name TEXT NOT NULL,
    version_tag TEXT NOT NULL,
    effective_from_ms INTEGER NOT NULL,
    effective_to_ms INTEGER NOT NULL,
    params_json TEXT NOT NULL,
    config_hash TEXT NOT NULL,
    is_active INTEGER NOT NULL DEFAULT 0,
    activated_at_ms INTEGER NOT NULL DEFAULT 0,
    PRIMARY KEY (operator_name, version_tag)
);
CREATE INDEX IF NOT EXISTS idx_operator_active
    ON operator_versions (operator_name, is_active);

CREATE TABLE IF NOT EXISTS ctr_prior_hierarchy (
    entity_level TEXT NOT NULL,
    entity_id TEXT NOT NULL,
    parent_level TEXT NOT NULL,
    parent_id TEXT NOT NULL,
    impressions INTEGER NOT NULL,
    clicks INTEGER NOT NULL,
    updated_ts_ms INTEGER NOT NULL,
    retired INTEGER NOT NULL DEFAULT 0,
    PRIMARY KEY (entity_level, entity_id)
);

CREATE TABLE IF NOT EXISTS ctr_prior_contributions (
    entity_level TEXT NOT NULL,
    entity_id TEXT NOT NULL,
    advertiser_id TEXT NOT NULL,
    impressions INTEGER NOT NULL,
    clicks INTEGER NOT NULL,
    updated_ts_ms INTEGER NOT NULL,
    PRIMARY KEY (entity_level, entity_id, advertiser_id)
);
CREATE INDEX IF NOT EXISTS idx_prior_contrib_advertiser
    ON ctr_prior_contributions (advertiser_id);

CREATE TABLE IF NOT EXISTS advertiser_withdrawals (
    withdrawal_id TEXT PRIMARY KEY,
    advertiser_id TEXT NOT NULL,
    scope_policy TEXT NOT NULL,
    status TEXT NOT NULL,
    affected_nodes_json TEXT NOT NULL,
    retired_node_keys_json TEXT NOT NULL,
    shared_preserved_node_keys_json TEXT NOT NULL,
    revoked_impressions INTEGER NOT NULL,
    revoked_clicks INTEGER NOT NULL,
    requested_at_ms INTEGER NOT NULL,
    completed_at_ms INTEGER NOT NULL DEFAULT 0
);
CREATE INDEX IF NOT EXISTS idx_withdrawal_advertiser
    ON advertiser_withdrawals (advertiser_id);

CREATE TABLE IF NOT EXISTS ctr_batch_publications (
    batch_id TEXT PRIMARY KEY,
    lineage_commit_seq INTEGER NOT NULL,
    status TEXT NOT NULL,
    withdrawal_id TEXT,
    published_at_ms INTEGER NOT NULL
);

CREATE TABLE IF NOT EXISTS feast_lineage_commits (
    commit_seq INTEGER PRIMARY KEY AUTOINCREMENT,
    batch_id TEXT NOT NULL UNIQUE,
    operator_name TEXT NOT NULL,
    operator_version TEXT NOT NULL,
    config_hash TEXT NOT NULL,
    request_count INTEGER NOT NULL,
    future_leak_blocked_count INTEGER NOT NULL,
    quarantined_excluded_count INTEGER NOT NULL,
    coldstart_fallback_count INTEGER NOT NULL,
    watermarks_json TEXT NOT NULL,
    quarantine_snapshot_json TEXT NOT NULL,
    batch_fingerprint TEXT NOT NULL,
    prev_lineage_hash TEXT NOT NULL,
    lineage_hash TEXT NOT NULL,
    created_at_ms INTEGER NOT NULL
);
"""


class FeastWalDatabase:
    """Thread-safe SQLite WAL database manager shared across CTR Feast services."""

    def __init__(self, db_path: str | Path) -> None:
        self.db_path = Path(db_path)
        self._lock = threading.RLock()
        if str(self.db_path) != ":memory:":
            self.db_path.parent.mkdir(parents=True, exist_ok=True)
        self._conn = self._open_connection()
        self.initialize_schema()

    def _open_connection(self) -> sqlite3.Connection:
        conn = sqlite3.connect(
            str(self.db_path),
            timeout=15.0,
            isolation_level=None,
            check_same_thread=False,
        )
        conn.row_factory = sqlite3.Row
        conn.execute("PRAGMA journal_mode=WAL;")
        conn.execute("PRAGMA synchronous=NORMAL;")
        conn.execute("PRAGMA foreign_keys=ON;")
        conn.execute("PRAGMA busy_timeout=5000;")
        return conn

    def initialize_schema(self) -> None:
        with self._lock:
            self._conn.executescript(SCHEMA_DDL)

    @contextlib.contextmanager
    def transaction(self) -> Iterator[sqlite3.Connection]:
        with self._lock:
            self._conn.execute("BEGIN IMMEDIATE;")
            try:
                yield self._conn
                self._conn.execute("COMMIT;")
            except Exception:
                self._conn.execute("ROLLBACK;")
                raise

    def query_all(self, sql: str, params: tuple[Any, ...] = ()) -> list[sqlite3.Row]:
        with self._lock:
            cursor = self._conn.execute(sql, params)
            return list(cursor.fetchall())

    def query_one(self, sql: str, params: tuple[Any, ...] = ()) -> sqlite3.Row | None:
        with self._lock:
            cursor = self._conn.execute(sql, params)
            return cursor.fetchone()

    def journal_mode(self) -> str:
        row = self.query_one("PRAGMA journal_mode;")
        return str(row[0]).lower() if row is not None else ""

    def close(self) -> None:
        with self._lock:
            self._conn.close()
