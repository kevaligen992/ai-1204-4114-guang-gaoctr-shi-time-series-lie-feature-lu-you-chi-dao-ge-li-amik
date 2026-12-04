"""Command-line interface for realtime_ctr_feast demo, degraded audit, and operational commands."""

from __future__ import annotations

import argparse
import json
import sys
import tempfile
from pathlib import Path
from typing import Any

from realtime_ctr_feast.api import FeastRuntime
from realtime_ctr_feast.coldstart_prior_fill import (
    PriorContribution,
    PriorHierarchyNode,
    WithdrawalScopePolicy,
    WithdrawalStatus,
)
from realtime_ctr_feast.core import (
    FeastError,
    OperatorConflictError,
    load_feast_config,
    read_json_file,
)
from realtime_ctr_feast.event_watermark_intake import AdStreamEvent
from realtime_ctr_feast.operator_version_router import OperatorVersionSpec
from realtime_ctr_feast.sequence_window_agg import AdServeRequest


def _sample_data_dir() -> Path:
    return Path(__file__).resolve().parents[2] / "sample_data"


def run_demo_scenario() -> dict[str, Any]:
    """Run normal stream intake, late-click quarantine, version switch v1->v2, and lineage diff."""
    sample_dir = _sample_data_dir()
    normal_fixture = read_json_file(sample_dir / "normal_ad_stream.json")
    switch_fixture = read_json_file(sample_dir / "version_switch_late_clicks.json")

    with tempfile.TemporaryDirectory(prefix="ctr_feast_demo_") as tmp_dir:
        tmp_path = Path(tmp_dir)
        runtime = FeastRuntime(
            db_path=tmp_path / "demo.sqlite3",
            config=load_feast_config(),
            manifest_path=tmp_path / "feast_lineage_manifest.json",
            bootstrap_default_operator=False,
        )
        try:
            for op_raw in normal_fixture["operator_versions"]:
                runtime.router.register_version(
                    OperatorVersionSpec.from_dict(op_raw), activate=True
                )
            priors = [
                PriorHierarchyNode.from_dict(p)
                for p in normal_fixture["prior_hierarchy"]
            ]
            runtime.coldstart.upsert_priors(priors)

            initial_events = [
                AdStreamEvent.from_dict(e) for e in normal_fixture["events"]
            ]
            ingest_phase1 = runtime.ingest_and_quarantine(initial_events)

            reqs_v1 = [AdServeRequest.from_dict(r) for r in normal_fixture["requests"]]
            batch_v1, parity_v1 = runtime.packager.verify_batch_single_parity(
                operator_name="ctr_seq_v1",
                requests=reqs_v1,
            )
            commit_v1 = runtime.lineage.record_batch_lineage(
                batch_v1, created_at_ms=1700000360500
            )

            # Phase 2: advance watermark, quarantine delayed clicks, switch to v2.0.0
            followup_events = [
                AdStreamEvent.from_dict(e) for e in switch_fixture["followup_events"]
            ]
            ingest_phase2 = runtime.ingest_and_quarantine(followup_events)

            next_spec = OperatorVersionSpec.from_dict(
                switch_fixture["next_operator_version"]
            )
            activated_v2 = runtime.router.register_version(
                next_spec, activate=True, activated_at_ms=1700000620000
            )

            reqs_v2 = [
                AdServeRequest.from_dict(r) for r in switch_fixture["followup_requests"]
            ]
            batch_v2, parity_v2 = runtime.packager.verify_batch_single_parity(
                operator_name="ctr_seq_v1",
                requests=reqs_v2,
            )
            commit_v2 = runtime.lineage.record_batch_lineage(
                batch_v2, created_at_ms=1700000660500
            )
            diff = runtime.lineage.diff_batches(commit_v1.batch_id, commit_v2.batch_id)
            verification = runtime.lineage.verify_audit_chain()

            return {
                "mode": "demo",
                "phase1_ingest": ingest_phase1,
                "batch_v1": batch_v1.to_dict(),
                "parity_v1": parity_v1.to_dict(),
                "phase2_ingest": ingest_phase2,
                "activated_operator": activated_v2.to_dict(),
                "batch_v2": batch_v2.to_dict(),
                "parity_v2": parity_v2.to_dict(),
                "lineage_diff": diff.to_dict(),
                "audit_verification": verification.to_dict(),
            }
        finally:
            runtime.close()


def run_degraded_scenario() -> dict[str, Any]:
    """Run dirty/degraded CTR edge cases verifying all numerical, leak, conflict, and parity guards."""
    sample_dir = _sample_data_dir()
    fixture = read_json_file(sample_dir / "degraded_ctr_scenarios.json")

    with tempfile.TemporaryDirectory(prefix="ctr_feast_degraded_") as tmp_dir:
        tmp_path = Path(tmp_dir)
        runtime = FeastRuntime(
            db_path=tmp_path / "degraded.sqlite3",
            config=load_feast_config(),
            manifest_path=tmp_path / "degraded_manifest.json",
            bootstrap_default_operator=False,
        )
        try:
            op_spec = OperatorVersionSpec.from_dict(fixture["operator_spec"])
            runtime.router.register_version(op_spec, activate=True)

            # Verify TRAP-25 overlapping window conflict rejection
            conflict_rejected = False
            conflict_message = ""
            try:
                bad_spec = OperatorVersionSpec.from_dict(
                    fixture["conflicting_operator_bait"]
                )
                runtime.router.register_version(bad_spec, activate=False)
            except OperatorConflictError as exc:
                conflict_rejected = True
                conflict_message = str(exc)

            priors = [
                PriorHierarchyNode.from_dict(p) for p in fixture["prior_hierarchy"]
            ]
            runtime.coldstart.upsert_priors(priors)

            events = [AdStreamEvent.from_dict(e) for e in fixture["events"]]
            ingest_result = runtime.ingest_and_quarantine(
                events=events,
                allowed_lateness_ms=300_000,
            )

            requests = [AdServeRequest.from_dict(r) for r in fixture["requests"]]
            batch, parity = runtime.packager.verify_batch_single_parity(
                operator_name=op_spec.operator_name,
                requests=requests,
                pad_value=-1234.5,
            )
            commit = runtime.lineage.record_batch_lineage(
                batch, created_at_ms=1700000300500
            )

            predicted = [row.smoothed_ctr for row in batch.rows]
            zero_pos_labels = [int(x) for x in fixture["empty_positive_eval_labels"]]
            calibration = runtime.coldstart.evaluate_slice_calibration(
                predicted_ctrs=predicted,
                labels=zero_pos_labels,
            )

            return {
                "mode": "degraded",
                "conflict_guard_triggered": conflict_rejected,
                "conflict_message": conflict_message,
                "ingest": ingest_result,
                "batch": batch.to_dict(),
                "parity_check": parity.to_dict(),
                "zero_positive_calibration": calibration.to_dict(),
                "lineage_commit": commit.to_dict(),
                "audit_verification": runtime.lineage.verify_audit_chain().to_dict(),
            }
        finally:
            runtime.close()


def _cmd_ingest_events(args: argparse.Namespace) -> dict[str, Any]:
    data = read_json_file(args.input)
    runtime = FeastRuntime(db_path=args.db, config=load_feast_config(args.config))
    try:
        if isinstance(data.get("prior_hierarchy"), list):
            nodes = [PriorHierarchyNode.from_dict(p) for p in data["prior_hierarchy"]]
            runtime.coldstart.upsert_priors(nodes)
        if isinstance(data.get("prior_contributions"), list):
            contribs = [
                PriorContribution.from_dict(c) for c in data["prior_contributions"]
            ]
            runtime.coldstart.upsert_contributions(contribs)
        events = [AdStreamEvent.from_dict(e) for e in data.get("events", [])]
        return runtime.ingest_and_quarantine(
            events=events,
            allowed_lateness_ms=args.allowed_lateness_ms,
        )
    finally:
        runtime.close()


def _cmd_switch_operator(args: argparse.Namespace) -> dict[str, Any]:
    runtime = FeastRuntime(db_path=args.db, config=load_feast_config(args.config))
    try:
        if args.spec:
            raw = read_json_file(args.spec)
            spec_dict = raw.get("next_operator_version", raw)
            spec = OperatorVersionSpec.from_dict(spec_dict)
            stored = runtime.router.register_version(
                spec=spec,
                activate=True,
                activated_at_ms=args.activated_at_ms,
            )
        else:
            stored = runtime.router.activate_version(
                operator_name=args.operator,
                version_tag=args.version,
                activated_at_ms=args.activated_at_ms or 0,
            )
        return {
            "active_operator": stored.to_dict(),
            "cache_stats": runtime.router.cache_stats().to_dict(),
        }
    finally:
        runtime.close()


def _cmd_assemble(args: argparse.Namespace) -> dict[str, Any]:
    data = read_json_file(args.requests)
    raw_reqs = data.get("requests", data.get("followup_requests", []))
    requests = [AdServeRequest.from_dict(r) for r in raw_reqs]
    runtime = FeastRuntime(db_path=args.db, config=load_feast_config(args.config))
    try:
        # Unfinished withdrawals block every batch publication path.
        runtime.coordinator.guard_no_pending_withdrawal()
        if args.verify_parity:
            batch, parity = runtime.packager.verify_batch_single_parity(
                operator_name=args.operator,
                requests=requests,
                batch_id=args.batch_id,
            )
            parity_payload = parity.to_dict()
        else:
            batch = runtime.packager.assemble_batch(
                operator_name=args.operator,
                requests=requests,
                batch_id=args.batch_id,
            )
            parity_payload = None
        receipt = runtime.coordinator.publish_batch(batch, requests)
        commit = runtime.lineage.get_commit_by_batch_id(batch.batch_id)
        return {
            "batch": batch.to_dict(),
            "lineage_commit": commit.to_dict() if commit is not None else None,
            "publication": receipt.to_dict(),
            "parity_check": parity_payload,
        }
    finally:
        runtime.close()


def _cmd_lineage(args: argparse.Namespace) -> dict[str, Any]:
    runtime = FeastRuntime(db_path=args.db, config=load_feast_config(args.config))
    try:
        commits = runtime.lineage.list_commits()
        diff_payload = None
        if args.from_batch and args.to_batch:
            diff_payload = runtime.lineage.diff_batches(
                args.from_batch, args.to_batch
            ).to_dict()
        return {
            "commits": [c.to_dict() for c in commits],
            "audit_verification": runtime.lineage.verify_audit_chain().to_dict(),
            "diff": diff_payload,
        }
    finally:
        runtime.close()


def _cmd_withdraw(args: argparse.Namespace) -> dict[str, Any]:
    """Stage, complete, roll back, or list advertiser withdrawal recalculations."""
    runtime = FeastRuntime(db_path=args.db, config=load_feast_config(args.config))
    try:
        if args.action == "begin":
            record = runtime.coldstart.begin_withdrawal(
                advertiser_id=args.advertiser,
                scope_policy=WithdrawalScopePolicy(args.scope_policy),
                withdrawal_id=args.withdrawal_id,
            )
            return {"withdrawal": record.to_dict()}
        if args.action == "complete":
            record = runtime.coldstart.complete_withdrawal(args.withdrawal_id)
            return {"withdrawal": record.to_dict()}
        if args.action == "rollback":
            record = runtime.coldstart.rollback_withdrawal(args.withdrawal_id)
            return {"withdrawal": record.to_dict()}
        records = runtime.coldstart.list_withdrawals()
        return {
            "withdrawals": [r.to_dict() for r in records],
            "pending_withdrawal_ids": [
                r.withdrawal_id
                for r in records
                if r.status is WithdrawalStatus.PENDING
            ],
            "withdrawn_advertiser_ids": sorted(
                runtime.coldstart.withdrawn_advertiser_ids()
            ),
            "publications": runtime.coordinator.list_publications(),
        }
    finally:
        runtime.close()


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="realtime-ctr-feast",
        description="Ad CTR real-time sequence feature version routing, late-click quarantine, and cold-start fallback CLI.",
    )
    parser.add_argument("--config", default=None, help="Path to ctr_feast.json config")
    sub = parser.add_subparsers(dest="command", required=True)

    sub.add_parser("demo", help="Run normal stream + version switch + quarantine demo")
    sub.add_parser("degraded", help="Run degraded edge-case audit (leak, Welford, zero-click, parity)")

    p_ingest = sub.add_parser("ingest-events", help="Ingest ad stream events into SQLite WAL")
    p_ingest.add_argument("--db", required=True)
    p_ingest.add_argument("--input", required=True)
    p_ingest.add_argument("--allowed-lateness-ms", type=int, default=None)

    p_switch = sub.add_parser("switch-operator", help="Register/activate CTR feature operator version")
    p_switch.add_argument("--db", required=True)
    p_switch.add_argument("--spec", default=None)
    p_switch.add_argument("--operator", default="ctr_seq_v1")
    p_switch.add_argument("--version", default="v1.0.0")
    p_switch.add_argument("--activated-at-ms", type=int, default=None)

    p_asm = sub.add_parser("assemble", help="Assemble CTR feature batch and record lineage")
    p_asm.add_argument("--db", required=True)
    p_asm.add_argument("--operator", default="ctr_seq_v1")
    p_asm.add_argument("--requests", required=True)
    p_asm.add_argument("--batch-id", default=None)
    p_asm.add_argument("--verify-parity", action="store_true")

    p_lin = sub.add_parser("lineage", help="Inspect lineage ledger and verify hash chain")
    p_lin.add_argument("--db", required=True)
    p_lin.add_argument("--from-batch", default=None)
    p_lin.add_argument("--to-batch", default=None)

    p_wd = sub.add_parser(
        "withdraw",
        help="Stage/complete/roll back advertiser withdrawal recalculation, or list records",
    )
    p_wd.add_argument("--db", required=True)
    p_wd.add_argument(
        "--action",
        choices=("begin", "complete", "rollback", "list"),
        default="list",
    )
    p_wd.add_argument("--advertiser", default=None)
    p_wd.add_argument("--withdrawal-id", default=None)
    p_wd.add_argument(
        "--scope-policy",
        choices=("scoped", "recompute"),
        default="scoped",
    )

    return parser


def main(argv: list[str] | None = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)
    try:
        if args.command == "demo":
            output = run_demo_scenario()
        elif args.command == "degraded":
            output = run_degraded_scenario()
        elif args.command == "ingest-events":
            output = _cmd_ingest_events(args)
        elif args.command == "switch-operator":
            output = _cmd_switch_operator(args)
        elif args.command == "assemble":
            output = _cmd_assemble(args)
        elif args.command == "lineage":
            output = _cmd_lineage(args)
        elif args.command == "withdraw":
            output = _cmd_withdraw(args)
        else:
            parser.error(f"Unsupported command: {args.command}")
            return 2
    except FeastError as exc:
        sys.stdout.write(
            json.dumps(
                {"error": str(exc), "error_type": type(exc).__name__},
                ensure_ascii=False,
                indent=2,
            )
            + "\n"
        )
        return 1
    sys.stdout.write(json.dumps(output, ensure_ascii=False, indent=2) + "\n")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
