"""End-to-end integration tests across all 7 CTR Feast modules, CLI subcommands, and stdlib HTTP API."""

from __future__ import annotations

import json
import tempfile
import threading
import unittest
import urllib.request
from pathlib import Path

from realtime_ctr_feast.api import FeastRuntime, create_feast_server, dispatch_feast
from realtime_ctr_feast.cli import run_degraded_scenario, run_demo_scenario
from realtime_ctr_feast.core import load_feast_config, read_json_file


class TestEndToEndFeast(unittest.TestCase):
    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        self.tmp_path = Path(self._tmp.name)
        self.sample_dir = Path(__file__).resolve().parents[1] / "sample_data"

    def tearDown(self) -> None:
        self._tmp.cleanup()

    def test_cli_demo_end_to_end_propagation(self) -> None:
        """CLI demo propagates watermarks, quarantined clicks, and operator v1->v2 into lineage diff."""
        result = run_demo_scenario()
        self.assertEqual(result["mode"], "demo")
        self.assertTrue(result["parity_v1"]["passed"])
        self.assertTrue(result["parity_v2"]["passed"])
        self.assertTrue(result["lineage_diff"]["operator_version_changed"])
        self.assertGreater(result["lineage_diff"]["watermark_deltas_ms"]["feed_main"], 0)
        self.assertEqual(result["lineage_diff"]["quarantine_total_delta"], 2)
        self.assertTrue(result["audit_verification"]["chain_valid"])

    def test_cli_degraded_all_guards_verified(self) -> None:
        """CLI degraded fixture verifies conflict rejection, future leak blocking, Welford, zero-click, and parity."""
        result = run_degraded_scenario()
        self.assertEqual(result["mode"], "degraded")
        self.assertTrue(result["conflict_guard_triggered"])
        self.assertTrue(result["parity_check"]["passed"])
        self.assertGreaterEqual(result["batch"]["total_future_leak_blocked"], 1)
        self.assertGreaterEqual(result["batch"]["coldstart_fallback_count"], 2)
        self.assertEqual(
            result["zero_positive_calibration"]["degraded_reason"],
            "zero_positive_clicks_in_slice",
        )
        self.assertTrue(result["audit_verification"]["chain_valid"])

    def test_dispatch_feast_full_api_workflow(self) -> None:
        """Pure dispatch_feast executes ingest -> activate -> assemble -> lineage with WAL propagation."""
        normal = read_json_file(self.sample_dir / "normal_ad_stream.json")
        switch = read_json_file(self.sample_dir / "version_switch_late_clicks.json")
        runtime = FeastRuntime(
            db_path=self.tmp_path / "api_dispatch.sqlite3",
            config=load_feast_config(),
        )
        try:
            st, health = dispatch_feast(runtime, "GET", "/healthz")
            self.assertEqual(st, 200)
            self.assertEqual(health["journal_mode"], "wal")

            st, routes = dispatch_feast(runtime, "GET", "/routes")
            self.assertEqual(st, 200)
            self.assertGreaterEqual(len(routes["routes"]), 6)

            st, ing1 = dispatch_feast(
                runtime,
                "POST",
                "/api/events/ingest",
                {
                    "events": normal["events"],
                    "prior_hierarchy": normal["prior_hierarchy"],
                },
            )
            self.assertEqual(st, 200)
            self.assertEqual(ing1["intake"]["accepted_count"], 5)

            st, asm1 = dispatch_feast(
                runtime,
                "POST",
                "/api/features/assemble",
                {
                    "operator_name": "ctr_seq_v1",
                    "requests": normal["requests"],
                    "batch_id": "api_b1",
                    "verify_parity": True,
                },
            )
            self.assertEqual(st, 200)
            self.assertTrue(asm1["parity_check"]["passed"])
            b1_id = asm1["lineage_commit"]["batch_id"]

            st, ing2 = dispatch_feast(
                runtime,
                "POST",
                "/api/events/ingest",
                {"events": switch["followup_events"]},
            )
            self.assertEqual(st, 200)
            self.assertEqual(ing2["intake"]["late_count"], 2)

            st, act = dispatch_feast(
                runtime,
                "POST",
                "/api/operators/activate",
                {"spec": switch["next_operator_version"], "activate": True},
            )
            self.assertEqual(st, 200)
            self.assertEqual(act["active_operator"]["version_tag"], "v2.0.0")

            st, asm2 = dispatch_feast(
                runtime,
                "POST",
                "/api/features/assemble",
                {
                    "operator_name": "ctr_seq_v1",
                    "requests": switch["followup_requests"],
                    "batch_id": "api_b2",
                },
            )
            self.assertEqual(st, 200)
            b2_id = asm2["lineage_commit"]["batch_id"]

            st, lin = dispatch_feast(
                runtime,
                "GET",
                f"/api/lineage?from_batch={b1_id}&to_batch={b2_id}",
            )
            self.assertEqual(st, 200)
            self.assertEqual(len(lin["commits"]), 2)
            self.assertTrue(lin["diff"]["operator_version_changed"])
            self.assertEqual(lin["diff"]["quarantine_total_delta"], 2)
            self.assertTrue(lin["audit_verification"]["chain_valid"])
        finally:
            runtime.close()

    def test_dispatch_feast_conflict_returns_409(self) -> None:
        """Submitting an overlapping operator window via HTTP API returns HTTP 409 Conflict."""
        degraded = read_json_file(self.sample_dir / "degraded_ctr_scenarios.json")
        runtime = FeastRuntime(
            db_path=self.tmp_path / "api_conflict.sqlite3",
            config=load_feast_config(),
        )
        try:
            st1, _ = dispatch_feast(
                runtime,
                "POST",
                "/api/operators/activate",
                {"spec": degraded["operator_spec"], "activate": True},
            )
            self.assertEqual(st1, 200)
            st2, err = dispatch_feast(
                runtime,
                "POST",
                "/api/operators/activate",
                {"spec": degraded["conflicting_operator_bait"], "activate": False},
            )
            self.assertEqual(st2, 409)
            self.assertEqual(err["error_type"], "OperatorConflictError")
        finally:
            runtime.close()

    def test_live_threading_http_server_roundtrip(self) -> None:
        """Live stdlib ThreadingHTTPServer handles /healthz and /api/features/assemble over TCP."""
        runtime = FeastRuntime(
            db_path=self.tmp_path / "live_http.sqlite3",
            config=load_feast_config(),
        )
        server = create_feast_server("127.0.0.1", 0, runtime)
        port = server.server_address[1]
        thread = threading.Thread(target=server.serve_forever, daemon=True)
        thread.start()
        try:
            with urllib.request.urlopen(f"http://127.0.0.1:{port}/healthz", timeout=3) as resp:
                self.assertEqual(resp.status, 200)
                health = json.loads(resp.read().decode("utf-8"))
                self.assertEqual(health["status"], "ok")

            req_body = json.dumps(
                {
                    "operator_name": "ctr_seq_v1",
                    "requests": [
                        {
                            "request_id": "live_r1",
                            "user_id": "u_cold",
                            "ad_id": "ad_new",
                            "campaign_id": "cmp_new",
                            "advertiser_id": "adv_new",
                            "category_id": "cat_new",
                            "request_ts_ms": 1700000300000,
                        }
                    ],
                }
            ).encode("utf-8")
            http_req = urllib.request.Request(
                f"http://127.0.0.1:{port}/api/features/assemble",
                data=req_body,
                headers={"Content-Type": "application/json"},
                method="POST",
            )
            with urllib.request.urlopen(http_req, timeout=3) as resp:
                self.assertEqual(resp.status, 200)
                body = json.loads(resp.read().decode("utf-8"))
                self.assertEqual(body["batch"]["coldstart_fallback_count"], 1)
                self.assertEqual(body["batch"]["rows"][0]["fallback_tier"], "global_prior")
        finally:
            server.shutdown()
            server.server_close()
            thread.join(timeout=3)
            runtime.close()
