"""Stdlib HTTP API server (ThreadingHTTPServer) and pure dispatch_feast router for CTR Feast."""

from __future__ import annotations

import argparse
import json
import os
import tempfile
import urllib.parse
from http import HTTPStatus
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Any

from realtime_ctr_feast.coldstart_prior_fill import (
    ColdStartPriorFillService,
    PriorHierarchyNode,
)
from realtime_ctr_feast.core import (
    FeastConfig,
    FeastError,
    FeastWalDatabase,
    OperatorConflictError,
    load_feast_config,
)
from realtime_ctr_feast.ctr_batch_packager import CtrBatchPackagerService
from realtime_ctr_feast.event_watermark_intake import (
    AdStreamEvent,
    WatermarkIntakeService,
)
from realtime_ctr_feast.feast_lineage_log import FeastLineageLogService
from realtime_ctr_feast.late_click_quarantine import LateClickQuarantineService
from realtime_ctr_feast.operator_version_router import (
    OperatorVersionRouterService,
    OperatorVersionSpec,
)
from realtime_ctr_feast.sequence_window_agg import (
    AdServeRequest,
    SequenceWindowAggService,
)

ROUTE_DIRECTORY: tuple[dict[str, str], ...] = (
    {"method": "GET", "path": "/healthz", "summary": "Service and SQLite WAL health check"},
    {"method": "GET", "path": "/routes", "summary": "List available CTR Feast API endpoints"},
    {"method": "POST", "path": "/api/events/ingest", "summary": "Ingest ad events and quarantine late clicks"},
    {"method": "POST", "path": "/api/operators/activate", "summary": "Register or activate CTR feature operator version"},
    {"method": "POST", "path": "/api/features/assemble", "summary": "Assemble leak-free CTR feature batch and record lineage"},
    {"method": "GET", "path": "/api/lineage", "summary": "Query chained feature-batch lineage and audit status"},
)


class FeastRuntime:
    """Wired runtime container joining all seven CTR Feast modules over SQLite WAL."""

    def __init__(
        self,
        db_path: str | Path,
        config: FeastConfig | None = None,
        manifest_path: str | Path | None = None,
        bootstrap_default_operator: bool = True,
    ) -> None:
        self.config = config or load_feast_config()
        self.db = FeastWalDatabase(db_path)
        self.intake = WatermarkIntakeService(
            db=self.db,
            bucket_size_ms=self.config.window_bucket_ms,
            allowed_lateness_ms=self.config.default_allowed_lateness_ms,
        )
        self.quarantine = LateClickQuarantineService(
            db=self.db,
            max_replay_lag_ms=self.config.max_quarantine_replay_lag_ms,
        )
        self.router = OperatorVersionRouterService(db=self.db)
        self.sequence = SequenceWindowAggService(
            intake_service=self.intake,
            quarantine_service=self.quarantine,
        )
        self.coldstart = ColdStartPriorFillService(
            db=self.db,
            global_prior_ctr=self.config.global_prior_ctr,
            global_prior_strength=self.config.global_prior_strength,
            coldstart_min_impressions=self.config.coldstart_min_impressions,
        )
        self.packager = CtrBatchPackagerService(
            router_service=self.router,
            sequence_service=self.sequence,
            coldstart_service=self.coldstart,
        )
        self.lineage = FeastLineageLogService(
            db=self.db,
            intake_service=self.intake,
            quarantine_service=self.quarantine,
            router_service=self.router,
            manifest_path=manifest_path,
        )
        if bootstrap_default_operator and self.config.default_operator:
            default_spec = OperatorVersionSpec.from_dict(self.config.default_operator)
            existing = self.router.get_version(
                default_spec.operator_name, default_spec.version_tag
            )
            if existing is None:
                self.router.register_version(default_spec, activate=True)

    def ingest_and_quarantine(
        self,
        events: list[AdStreamEvent],
        allowed_lateness_ms: int | None = None,
    ) -> dict[str, Any]:
        intake_summary = self.intake.ingest_events(
            events=events,
            allowed_lateness_ms=allowed_lateness_ms,
        )
        quarantined = self.quarantine.quarantine_events(intake_summary.late_events)
        return {
            "intake": intake_summary.to_dict(),
            "newly_quarantined": [q.to_dict() for q in quarantined],
            "quarantine_audit": self.quarantine.get_audit_snapshot().to_dict(),
        }

    def close(self) -> None:
        self.db.close()


def dispatch_feast(
    runtime: FeastRuntime,
    method: str,
    raw_path: str,
    body: dict[str, Any] | None = None,
) -> tuple[int, dict[str, Any]]:
    """Pure HTTP request dispatcher usable both by ThreadingHTTPServer and unit tests."""
    parsed = urllib.parse.urlsplit(raw_path)
    path = parsed.path.rstrip("/") or "/"
    query = urllib.parse.parse_qs(parsed.query)
    verb = method.upper()
    payload = body or {}

    try:
        if verb == "GET" and path == "/healthz":
            audit = runtime.lineage.verify_audit_chain()
            return HTTPStatus.OK, {
                "status": "ok",
                "service": runtime.config.service_name,
                "journal_mode": runtime.db.journal_mode(),
                "channels": len(runtime.intake.list_checkpoints()),
                "registered_operators": len(runtime.router.list_versions()),
                "lineage_chain_valid": audit.chain_valid,
            }

        if verb == "GET" and path == "/routes":
            return HTTPStatus.OK, {
                "service": runtime.config.service_name,
                "routes": list(ROUTE_DIRECTORY),
            }

        if verb == "POST" and path == "/api/events/ingest":
            raw_events = payload.get("events", [])
            if not isinstance(raw_events, list):
                return HTTPStatus.BAD_REQUEST, {"error": "'events' must be a JSON array"}
            events = [AdStreamEvent.from_dict(item) for item in raw_events]
            priors_raw = payload.get("prior_hierarchy", [])
            priors_upserted = 0
            if isinstance(priors_raw, list) and priors_raw:
                nodes = [PriorHierarchyNode.from_dict(p) for p in priors_raw]
                priors_upserted = runtime.coldstart.upsert_priors(nodes)
            allowed_lateness = payload.get("allowed_lateness_ms")
            result = runtime.ingest_and_quarantine(
                events=events,
                allowed_lateness_ms=int(allowed_lateness)
                if allowed_lateness is not None
                else None,
            )
            result["priors_upserted"] = priors_upserted
            return HTTPStatus.OK, result

        if verb == "POST" and path == "/api/operators/activate":
            if "spec" in payload and isinstance(payload["spec"], dict):
                spec = OperatorVersionSpec.from_dict(payload["spec"])
                activated_at = payload.get("activated_at_ms")
                stored = runtime.router.register_version(
                    spec=spec,
                    activate=bool(payload.get("activate", True)),
                    activated_at_ms=int(activated_at) if activated_at is not None else None,
                )
            else:
                op_name = str(payload.get("operator_name", "")).strip()
                ver_tag = str(payload.get("version_tag", "")).strip()
                act_ts = int(payload.get("activated_at_ms", 0))
                if not op_name or not ver_tag:
                    return HTTPStatus.BAD_REQUEST, {
                        "error": "Provide 'spec' or both 'operator_name' and 'version_tag'"
                    }
                stored = runtime.router.activate_version(op_name, ver_tag, act_ts)
            return HTTPStatus.OK, {
                "active_operator": stored.to_dict(),
                "cache_stats": runtime.router.cache_stats().to_dict(),
            }

        if verb == "POST" and path == "/api/features/assemble":
            op_name = str(payload.get("operator_name", "ctr_seq_v1"))
            raw_requests = payload.get("requests", [])
            if not isinstance(raw_requests, list) or not raw_requests:
                return HTTPStatus.BAD_REQUEST, {
                    "error": "'requests' must be a non-empty JSON array"
                }
            requests = [AdServeRequest.from_dict(r) for r in raw_requests]
            verify_parity = bool(payload.get("verify_parity", False))
            batch_id = payload.get("batch_id")
            if verify_parity:
                batch, parity = runtime.packager.verify_batch_single_parity(
                    operator_name=op_name,
                    requests=requests,
                    batch_id=str(batch_id) if batch_id else None,
                )
                parity_dict = parity.to_dict()
            else:
                batch = runtime.packager.assemble_batch(
                    operator_name=op_name,
                    requests=requests,
                    batch_id=str(batch_id) if batch_id else None,
                )
                parity_dict = None
            commit = runtime.lineage.record_batch_lineage(batch)
            return HTTPStatus.OK, {
                "batch": batch.to_dict(),
                "lineage_commit": commit.to_dict(),
                "parity_check": parity_dict,
            }

        if verb == "GET" and path == "/api/lineage":
            commits = runtime.lineage.list_commits()
            verification = runtime.lineage.verify_audit_chain()
            from_batch = query.get("from_batch", [None])[0]
            to_batch = query.get("to_batch", [None])[0]
            diff_dict = None
            if from_batch and to_batch:
                diff_dict = runtime.lineage.diff_batches(from_batch, to_batch).to_dict()
            return HTTPStatus.OK, {
                "commits": [c.to_dict() for c in commits],
                "audit_verification": verification.to_dict(),
                "diff": diff_dict,
                "watermarks": {
                    k: v.to_dict() for k, v in runtime.intake.list_checkpoints().items()
                },
                "quarantine_audit": runtime.quarantine.get_audit_snapshot().to_dict(),
            }

        return HTTPStatus.NOT_FOUND, {"error": f"Unknown route: {verb} {path}"}

    except OperatorConflictError as exc:
        return HTTPStatus.CONFLICT, {"error": str(exc), "error_type": type(exc).__name__}
    except FeastError as exc:
        return HTTPStatus.BAD_REQUEST, {"error": str(exc), "error_type": type(exc).__name__}
    except (KeyError, ValueError, TypeError) as exc:
        return HTTPStatus.BAD_REQUEST, {"error": str(exc), "error_type": type(exc).__name__}


def create_feast_server(
    host: str,
    port: int,
    runtime: FeastRuntime,
) -> ThreadingHTTPServer:
    """Create a ThreadingHTTPServer bound to the given FeastRuntime."""

    class FeastRequestHandler(BaseHTTPRequestHandler):
        def _send_json(self, status_code: int, payload: dict[str, Any]) -> None:
            raw = json.dumps(payload, ensure_ascii=False, sort_keys=True).encode("utf-8")
            self.send_response(int(status_code))
            self.send_header("Content-Type", "application/json; charset=utf-8")
            self.send_header("Content-Length", str(len(raw)))
            self.end_headers()
            self.wfile.write(raw)

        def _read_json_body(self) -> tuple[dict[str, Any] | None, str | None]:
            length_hdr = self.headers.get("Content-Length", "0")
            try:
                content_length = int(length_hdr)
            except ValueError:
                return None, "Invalid Content-Length header"
            if content_length <= 0:
                return {}, None
            raw_bytes = self.rfile.read(content_length)
            try:
                decoded = json.loads(raw_bytes.decode("utf-8"))
            except (UnicodeDecodeError, json.JSONDecodeError) as exc:
                return None, f"Malformed JSON payload: {exc}"
            if not isinstance(decoded, dict):
                return None, "Request body must be a JSON object"
            return decoded, None

        def do_GET(self) -> None:
            status, payload = dispatch_feast(runtime, "GET", self.path, None)
            self._send_json(status, payload)

        def do_POST(self) -> None:
            body, err = self._read_json_body()
            if err is not None:
                self._send_json(HTTPStatus.BAD_REQUEST, {"error": err})
                return
            status, payload = dispatch_feast(runtime, "POST", self.path, body)
            self._send_json(status, payload)

        def log_message(self, format: str, *args: Any) -> None:
            return

    return ThreadingHTTPServer((host, port), FeastRequestHandler)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        description="Run the realtime_ctr_feast stdlib ThreadingHTTPServer."
    )
    parser.add_argument("--host", default="0.0.0.0")
    parser.add_argument("--port", type=int, default=8000)
    parser.add_argument(
        "--db",
        default=os.environ.get(
            "FEAST_DB_PATH",
            str(Path(tempfile.gettempdir()) / "realtime_ctr_feast.sqlite3"),
        ),
    )
    parser.add_argument("--config", default=os.environ.get("FEAST_CONFIG_PATH"))
    args = parser.parse_args(argv)

    cfg = load_feast_config(args.config)
    runtime = FeastRuntime(db_path=args.db, config=cfg)
    server = create_feast_server(args.host, args.port, runtime)
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        pass
    finally:
        server.server_close()
        runtime.close()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
