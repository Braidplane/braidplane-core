"""Hermetic coverage for the demo's run evidence and ownership checks."""

import io
import json
import shutil
import tempfile
import unittest
from copy import deepcopy
from pathlib import Path
from unittest.mock import Mock, patch
from urllib.error import HTTPError

from scripts.installation import demo, demo_pipeline, demo_report


class BundleDirectoryTest(unittest.TestCase):
    def test_selects_only_one_installed_bundle(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp).resolve()
            with self.assertRaisesRegex(ValueError, "Extract a verified"):
                demo.bundle_directory(root)
            for name in ("braidplane-one", "braidplane-two"):
                bundle = root / ".worktree/settlement" / name
                (bundle / "scripts/installation").mkdir(parents=True)
                (bundle / "scripts/installation/demo.py").touch()
                (bundle / "release.json").touch()
                if name == "braidplane-one":
                    self.assertEqual(demo.bundle_directory(root), bundle)
            with self.assertRaisesRegex(ValueError, "Multiple demo bundles"):
                demo.bundle_directory(root)
            (root / "release.json").touch()
            self.assertEqual(demo.bundle_directory(root), root)

    def test_checkout_forwards_options_and_exit_status(self):
        with (
            patch.object(demo, "bundle_directory", return_value=Path("/fixture")) as select,
            patch.object(demo.subprocess, "run") as run,
            patch.object(demo.sys, "argv", ["demo", "reset", "--headless"]),
            self.assertRaises(SystemExit) as exit_status,
        ):
            run.return_value.returncode = 1
            demo.main()
        select.assert_called_once_with(demo.ROOT)
        self.assertEqual(run.call_args.kwargs["cwd"], Path("/fixture"))
        self.assertEqual(run.call_args.args[0][-2:], ["reset", "--headless"])
        self.assertEqual(exit_status.exception.code, 1)


class SettlementDemoTest(unittest.TestCase):
    def setUp(self):
        fixture = json.loads((demo.ASSETS / "expected.json").read_text())
        rows = fixture["comparisons"]
        for row in rows + fixture["totals"]:
            row["run_id"] = "review-test"
        fixture["lines"] = [
            {
                key: value
                for key, value in row.items()
                if key not in {"ledger_gross", "ledger_order_id", "difference", "run_id", "unmatched"}
            }
            for row in rows
        ]
        fixture["ledger"] = [
            {
                "provider_event_id": row["provider_event_id"],
                "event_type": row["event_type"],
                "currency": row["currency"],
                "order_id": row["ledger_order_id"],
                "ledger_gross": row["ledger_gross"],
            }
            for row in rows
            if not row["unmatched"]
        ]
        self.data = fixture
        steps = []
        snapshots = []
        for name in demo_pipeline.OPERATIONS:
            kind = "query" if name == "compare-lines" else "sink"
            steps.append({"slug": name, "kind": kind, "sink": {"input": "compare-lines"}})
            snapshots.append(
                {
                    "step": name,
                    "kind": kind,
                    "input": {
                        "operation_ref": name,
                        "data_source_slug": "settlement",
                        "sink_delivery_outcome": "confirmed",
                    },
                    "output": {"details": {"row_count": 1 if name == "write-totals" else 3}},
                }
            )
        self.version = {"spec_hash": "version", "spec": {"steps": steps}}
        self.record = {
            "metadata": {
                "status": "succeeded",
                "run_slug": "review-test",
                "pipeline_version_spec_hash": "version",
                "pipeline_slug": "settlement",
                "environment_slug": "dev",
            },
            "timeline": {"snapshots": snapshots},
        }

    def verify(self):
        return demo_report.verify(self.record, self.version, self.data)

    def test_exact_run(self):
        model, edges = self.verify()
        self.assertEqual(len(edges), 2)
        self.assertIsNone(model["comparisons"][2]["expected"])
        self.assertEqual(model["lineageUrl"], "review-test.html#lineage")
        for table in ("totals", "comparisons"):
            self.data[table][0]["run_id"] = "previous"
            with self.assertRaises(ValueError):
                self.verify()
            self.data[table][0]["run_id"] = "review-test"
        self.data["totals"][0]["reported_net"] += 1
        with self.assertRaises(ValueError):
            self.verify()

    def test_missing_delivery(self):
        self.record["timeline"]["snapshots"][-1]["input"]["sink_delivery_outcome"] = "unknown"
        with self.assertRaises(ValueError):
            self.verify()
        self.record["timeline"]["snapshots"].pop()
        with self.assertRaises(ValueError):
            self.verify()

    def test_failed_validation_never_deploys(self):
        core = demo_pipeline.Core.__new__(demo_pipeline.Core)
        core.call = Mock(
            side_effect=[
                {
                    "current_version_spec_hash": "a" * 64,
                    "last_applied_commit": "abc",
                    "source_ref": "refs/heads/main",
                    "source_path": "pipelines/settlement.pipeline.yaml",
                    "sync_status": "synced",
                },
                {"data_source_bindings": []},
                {
                    "source": {
                        "commit": "abc",
                        "ref": "refs/heads/main",
                        "data_source_slug": "recipe",
                        "repo": "demo",
                    }
                },
                {"synced": [{"spec_hash": "a" * 64}]},
                {},
                {"valid": False, "diagnostics": []},
            ]
        )
        runtime = Mock()
        runtime.compose.side_effect = ["abc", (demo.ASSETS / "settlement.pipeline.yaml").read_text().strip()]
        with self.assertRaisesRegex(ValueError, "validation failed"):
            core.deploy(runtime)
        self.assertEqual(core.call.call_args.args[0], demo_pipeline.TARGET + ":revalidate")

    def test_busy_run_blocks_reset(self):
        runtime = Mock()
        runtime.sql.return_value = "review-" + "0" * 20 + "|" + "a" * 64
        with patch.object(demo_pipeline, "Core") as core:
            core.return_value.call.return_value = {"metadata": {"status": "running"}}
            with self.assertRaisesRegex(ValueError, "still active"):
                demo_pipeline.execute(runtime, True)
        runtime.sql.assert_called_once_with("SELECT run_id, spec_hash FROM demo_run;")

    def test_cleanup_refuses_jobs_that_outlive_the_launcher(self):
        with tempfile.TemporaryDirectory() as tmp, patch.object(demo, "STATE", Path(tmp)):
            (demo.STATE / "bootstrapped").touch()
            runtime = Mock()
            runtime.compose.return_value = "database\nworker"
            runtime.operator_exists.return_value = True
            with self.assertRaisesRegex(ValueError, "still be active"):
                demo.Demo.clean(runtime)
            self.assertEqual([call.args[0] for call in runtime.compose.call_args_list], ["ps"])
            self.assertTrue((demo.STATE / "bootstrapped").exists())

    def test_runtime_requires_local_port_isolation(self):
        with (
            patch.object(demo, "check_runtime", return_value={"engine": "27.5.1"}),
            self.assertRaisesRegex(ValueError, "Engine 28"),
        ):
            demo.check_demo_runtime({})

    def test_non_json_error_retains_status(self):
        core = demo_pipeline.Core.__new__(demo_pipeline.Core)
        core.base, core.headers, core.http = "https://127.0.0.1/api", {}, Mock()
        core.http.open.side_effect = HTTPError(core.base, 502, "Gateway", {}, io.BytesIO(b"unavailable"))
        with self.assertRaisesRegex(ValueError, "GET /users/profile returned 502"):
            core.call("/users/profile")

    def test_interrupted_setup_removes_only_owned_staging(self):
        with tempfile.TemporaryDirectory() as tmp, patch.object(demo, "STATE", Path(tmp) / ".settlement-demo"):
            stage = demo.STATE.with_suffix(".init")
            stage.mkdir()
            (stage / "ca.key").write_text("synthetic")
            receipt = demo.STATE.with_suffix(".initializing")
            receipt.write_text(json.dumps(demo.directory_identity(stage)))
            original = stage.rename(Path(tmp) / "original")
            stage.mkdir()
            with self.assertRaisesRegex(ValueError, "different directory"):
                demo.operate("cleanup")
            stage.rmdir()
            original.rename(stage)
            demo.operate("cleanup")
            self.assertFalse(stage.exists())
            self.assertFalse(receipt.exists())

    def test_interrupted_file_cleanup(self):
        with tempfile.TemporaryDirectory() as tmp, patch.object(demo, "STATE", Path(tmp) / ".settlement-demo"):
            demo.STATE.mkdir()
            receipt = demo.STATE.with_suffix(".removed")
            receipt.write_text(json.dumps(demo.directory_identity(demo.STATE)))
            (demo.STATE / "runtime.env").touch()
            demo.operate("cleanup")
            self.assertFalse(demo.STATE.exists())
            self.assertFalse(receipt.exists())

    def test_unrelated_installation_is_preserved(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            installation = root / "existing"
            installation.mkdir()
            for name in ("database.env", "runtime.env", "release.env", "data"):
                (installation / name).write_text("unchanged")
            with (
                patch.object(demo, "STATE", root / ".settlement-demo"),
                patch.object(demo, "subprocess") as commands,
            ):
                demo.operate("cleanup")
                demo.STATE.symlink_to(installation)
                for action in ("run", "cleanup", "reset"):
                    with self.assertRaisesRegex(ValueError, "unrecognized"):
                        demo.operate(action)
                self.assertFalse(commands.mock_calls)
            self.assertEqual([p.read_text() for p in installation.iterdir()], ["unchanged"] * 4)

    def snapshot(self, name, kind, outcome=None, rows=None):
        snapshot = {
            "step": name,
            "kind": kind,
            "input": {"operation_ref": name, "data_source_slug": "settlement"},
        }
        if outcome is not None:
            snapshot["input"]["sink_delivery_outcome"] = outcome
        if rows is not None:
            snapshot["output"] = {"details": {"row_count": rows}}
        elif kind == "sink":
            snapshot["output"] = None
        return snapshot

    def failed_record(self, failed_step, snapshots):
        self.record["metadata"]["status"] = "failed"
        self.record["metadata"]["failed_step"] = failed_step
        self.record["timeline"]["status"] = "failed"
        self.record["timeline"]["failure"] = {
            "step": failed_step,
            "error": "private failure detail with synthetic-secret",
        }
        self.record["timeline"]["snapshots"] = snapshots
        return self.record

    def write_totals_failure(self):
        return self.failed_record(
            "write-totals",
            [
                self.snapshot("compare-lines", "query", rows=3),
                self.snapshot("write-comparisons", "sink", outcome="confirmed", rows=3),
                self.snapshot("write-totals", "sink", outcome="failed"),
            ],
        )

    def test_failed_write_totals_reports_confirmed_partial_delivery(self):
        record = self.write_totals_failure()
        model, lineage = demo_report.verify_failed(
            record, self.version, {"comparisons": 3, "totals": 0}, "review-test", "version"
        )
        self.assertEqual(model["state"], "partial")
        self.assertIn("Run failed at write-totals.", model["detail"])
        self.assertIn("write-comparisons wrote 3 comparison rows", model["detail"])
        self.assertIn("write-totals wrote no batch totals", model["detail"])
        self.assertIn("replace these partial writes", model["nextStep"])
        self.assertIn("python3 -m scripts.installation.demo reset", model["nextStep"])
        self.assertEqual(model["runUrl"], "review-test.html")
        self.assertEqual(model["lineageUrl"], "review-test.html#lineage")
        self.assertEqual(
            lineage,
            ["compare-lines → write-comparisons · 3 rows confirmed", "write-totals · failed"],
        )
        serialized = json.dumps(model)
        self.assertNotIn("private failure detail", serialized)
        self.assertNotIn("synthetic-secret", serialized)

    def test_failed_compare_lines_reports_confirmed_failure_without_writes(self):
        record = self.failed_record("compare-lines", [self.snapshot("compare-lines", "query")])
        model, lineage = demo_report.verify_failed(
            record, self.version, {"comparisons": 0, "totals": 0}, "review-test", "version"
        )
        self.assertEqual(model["state"], "error")
        self.assertEqual(
            model["detail"],
            "Run failed at compare-lines. No settlement rows were written for this attempt.",
        )
        self.assertIn("replace this report with a new run", model["nextStep"])
        self.assertEqual(lineage, ["compare-lines · failed"])

    def test_failed_write_comparisons_reports_no_confirmed_writes(self):
        record = self.failed_record(
            "write-comparisons",
            [
                self.snapshot("compare-lines", "query", rows=3),
                self.snapshot("write-comparisons", "sink", outcome="failed"),
            ],
        )
        model, lineage = demo_report.verify_failed(
            record, self.version, {"comparisons": 0, "totals": 0}, "review-test", "version"
        )
        self.assertEqual(model["state"], "error")
        self.assertEqual(
            model["detail"],
            "Run failed at write-comparisons. write-comparisons wrote no comparison rows.",
        )
        self.assertEqual(lineage, ["write-comparisons · failed"])

    def test_unverified_or_inconsistent_failure_evidence_never_claims_partial_delivery(self):
        record = self.write_totals_failure()
        for run_id, version_hash in (
            ("review-other", "version"),
            ("review-test", "other"),
            ("review-test'; DROP TABLE settlement_totals; --", "version"),
        ):
            with self.assertRaises(ValueError):
                demo_report.verify_failed(
                    record, self.version, {"comparisons": 3, "totals": 0}, run_id, version_hash
                )
        for counts in (
            {"comparisons": 2, "totals": 0},
            {"comparisons": 3, "totals": 1},
            {"comparisons": 0, "totals": 0},
        ):
            with self.assertRaises(ValueError):
                demo_report.verify_failed(record, self.version, counts, "review-test", "version")
        succeeded = deepcopy(record)
        succeeded["metadata"]["status"] = "succeeded"
        with self.assertRaises(ValueError):
            demo_report.verify_failed(
                succeeded, self.version, {"comparisons": 3, "totals": 0}, "review-test", "version"
            )
        missing_failure = deepcopy(record)
        missing_failure["timeline"].pop("failure")
        with self.assertRaises(ValueError):
            demo_report.verify_failed(
                missing_failure, self.version, {"comparisons": 3, "totals": 0}, "review-test", "version"
            )
        unknown_step = deepcopy(record)
        unknown_step["timeline"]["failure"]["step"] = "write-other"
        with self.assertRaises(ValueError):
            demo_report.verify_failed(
                unknown_step, self.version, {"comparisons": 3, "totals": 0}, "review-test", "version"
            )
        confirmed_failure = deepcopy(record)
        for snapshot in confirmed_failure["timeline"]["snapshots"]:
            if snapshot["step"] == "write-totals":
                snapshot["input"]["sink_delivery_outcome"] = "confirmed"
                snapshot["output"] = {"details": {"row_count": 1}}
        with self.assertRaises(ValueError):
            demo_report.verify_failed(
                confirmed_failure, self.version, {"comparisons": 3, "totals": 1}, "review-test", "version"
            )
        inconsistent_query = deepcopy(record)
        inconsistent_query["timeline"]["snapshots"][0]["output"]["details"]["row_count"] = 2
        with self.assertRaises(ValueError):
            demo_report.verify_failed(
                inconsistent_query, self.version, {"comparisons": 3, "totals": 0}, "review-test", "version"
            )

    def test_write_counts_are_scoped_to_the_exact_attempt(self):
        demo = Mock()
        demo.sql.return_value = '{"comparisons": 3, "totals": 0}'
        self.assertEqual(demo_report.read_counts(demo, "review-test"), {"comparisons": 3, "totals": 0})
        statement = demo.sql.call_args.args[0]
        self.assertEqual(statement.count("WHERE run_id = 'review-test'"), 2)
        for bad in ("review'; DROP TABLE settlement_totals; --", "", None):
            with self.assertRaises(ValueError):
                demo_report.read_counts(demo, bad)

    def complete_assets(self, root):
        assets = root / "assets"
        shutil.copytree(demo.ASSETS, assets)
        for extension in ("js", "css"):
            shutil.copyfile(
                demo.ROOT / f"frontend/assets/{extension}/settlement-review.{extension}",
                assets / f"settlement-review.{extension}",
            )
        return assets

    def test_progress_and_unavailable_reports_replace_stale_figures(self):
        with tempfile.TemporaryDirectory() as tmp, patch.object(
            demo_report, "STATE", Path(tmp) / ".settlement-demo"
        ), patch.object(demo_report, "ASSETS", self.complete_assets(Path(tmp))):
            demo_report.STATE.mkdir()
            results = demo_report.STATE / "results"
            results.mkdir()
            stale = {"state": "ready", "currency": "EUR", "net": 10650, "fees": 350, "comparisons": []}
            (results / "report.json").write_text(json.dumps(stale))
            demo_report.publish_progress(Mock(), "review-test")
            report = json.loads((results / "report.json").read_text())
            self.assertEqual(report["state"], "loading")
            self.assertIn("review-test", report["detail"])
            self.assertNotIn("10650", json.dumps(report))
            for asset in ("settlement-review.js", "settlement-review.css", "index.html", "page.js", "page.css"):
                self.assertTrue((results / asset).is_file())
            demo_report.publish_unavailable(Mock())
            report = json.loads((results / "report.json").read_text())
            self.assertEqual(report["state"], "unavailable")
            self.assertIn("python3 -m scripts.installation.demo reset", report["nextStep"])
            self.assertNotIn("10650", json.dumps(report))

    def test_publish_failure_writes_failed_run_evidence_and_preserves_it(self):
        with tempfile.TemporaryDirectory() as tmp, patch.object(
            demo_report, "STATE", Path(tmp) / ".settlement-demo"
        ), patch.object(demo_report, "ASSETS", self.complete_assets(Path(tmp))):
            demo_report.STATE.mkdir()
            (demo_report.STATE / "results").mkdir()
            record = self.write_totals_failure()
            demo = Mock()
            demo.sql.return_value = '{"comparisons": 3, "totals": 0}'
            demo_report.publish_progress(demo, "review-test")
            demo_report.publish_failure(demo, record, self.version, "review-test", "version")
            report = json.loads((demo_report.STATE / "results" / "report.json").read_text())
            self.assertEqual(report["state"], "partial")
            self.assertEqual(report["runUrl"], "review-test.html")
            self.assertNotIn("private failure detail", json.dumps(report))
            page = (demo_report.STATE / "results" / "review-test.html").read_text()
            self.assertIn("<h1>Run review-test</h1>", page)
            self.assertIn("compare-lines → write-comparisons · 3 rows confirmed", page)
            self.assertIn("write-totals · failed", page)
            demo_report.publish_unavailable(demo)
            self.assertEqual(
                json.loads((demo_report.STATE / "results" / "report.json").read_text())["state"],
                "partial",
            )
            demo_report.publish_unavailable(demo, preserve=False)
            self.assertEqual(
                json.loads((demo_report.STATE / "results" / "report.json").read_text())["state"],
                "unavailable",
            )

    def test_publish_failure_uses_unavailable_when_evidence_cannot_be_verified(self):
        with tempfile.TemporaryDirectory() as tmp, patch.object(
            demo_report, "STATE", Path(tmp) / ".settlement-demo"
        ), patch.object(demo_report, "ASSETS", self.complete_assets(Path(tmp))):
            demo_report.STATE.mkdir()
            (demo_report.STATE / "results").mkdir()
            demo = Mock()
            demo.sql.return_value = '{"comparisons": 3, "totals": 0}'
            demo_report.publish_progress(demo, "review-test")
            demo_report.publish_failure(demo, None, None, "review-test", "version")
            report = json.loads((demo_report.STATE / "results" / "report.json").read_text())
            self.assertEqual(report["state"], "unavailable")
            self.assertIn("python3 -m scripts.installation.demo reset", report["nextStep"])
            self.assertFalse((demo_report.STATE / "results" / "review-test.html").exists())
            demo.sql.return_value = "not json"
            demo_report.publish_failure(demo, self.write_totals_failure(), self.version, "review-test", "version")
            self.assertEqual(
                json.loads((demo_report.STATE / "results" / "report.json").read_text())["state"],
                "unavailable",
            )

    def test_publish_success_keeps_verified_report_and_run_page(self):
        with tempfile.TemporaryDirectory() as tmp, patch.object(
            demo_report, "STATE", Path(tmp) / ".settlement-demo"
        ), patch.object(demo_report, "ASSETS", self.complete_assets(Path(tmp))):
            demo_report.STATE.mkdir()
            (demo_report.STATE / "results").mkdir()
            demo = Mock()
            demo.sql.return_value = json.dumps(self.data)
            demo.port.return_value = 8080
            demo_report.publish_progress(demo, "review-test")
            url = demo_report.publish(demo, self.record, self.version)
            self.assertEqual(url, "http://127.0.0.1:8080/")
            report = json.loads((demo_report.STATE / "results" / "report.json").read_text())
            self.assertEqual(report["state"], "ready")
            self.assertEqual(report["net"], 10650)
            self.assertEqual(report["lineageUrl"], "review-test.html#lineage")
            page = (demo_report.STATE / "results" / "review-test.html").read_text()
            self.assertIn("<h1>Run review-test</h1>", page)
            self.assertEqual(page.count("<li>"), 2)

    def test_submit_publishes_verified_failure_without_retrying(self):
        with tempfile.TemporaryDirectory() as tmp, patch.object(
            demo_report, "STATE", Path(tmp) / ".settlement-demo"
        ), patch.object(demo_report, "ASSETS", self.complete_assets(Path(tmp))):
            demo_report.STATE.mkdir()
            (demo_report.STATE / "results").mkdir()
            record = self.write_totals_failure()
            demo = Mock()
            demo.sql.return_value = '{"comparisons": 3, "totals": 0}'
            core = Mock()
            core.run.side_effect = ValueError("run review-test failed: write-totals")
            core.call.side_effect = [record, self.version]
            with self.assertRaisesRegex(ValueError, "write-totals"):
                demo_pipeline.submit(demo, core, "review-test", "version")
            self.assertEqual(core.run.call_count, 1)
            self.assertEqual(
                [call.args[0] for call in core.call.call_args_list],
                [demo_pipeline.ENV + "/runs/review-test", demo_pipeline.PIPELINE + "/versions/version"],
            )
            report = json.loads((demo_report.STATE / "results" / "report.json").read_text())
            self.assertEqual(report["state"], "partial")
            self.assertEqual(report["runUrl"], "review-test.html")
            self.assertTrue((demo_report.STATE / "results" / "review-test.html").is_file())

    def test_submit_marks_unavailable_when_failure_record_cannot_be_read(self):
        with tempfile.TemporaryDirectory() as tmp, patch.object(
            demo_report, "STATE", Path(tmp) / ".settlement-demo"
        ), patch.object(demo_report, "ASSETS", self.complete_assets(Path(tmp))):
            demo_report.STATE.mkdir()
            (demo_report.STATE / "results").mkdir()
            demo = Mock()
            core = Mock()
            core.run.side_effect = ValueError("run review-test failed")
            core.call.side_effect = ValueError("GET /runs/review-test returned 502")
            with self.assertRaisesRegex(ValueError, "failed"):
                demo_pipeline.submit(demo, core, "review-test", "version")
            self.assertEqual(core.run.call_count, 1)
            report = json.loads((demo_report.STATE / "results" / "report.json").read_text())
            self.assertEqual(report["state"], "unavailable")
            self.assertIn("python3 -m scripts.installation.demo reset", report["nextStep"])
            self.assertFalse((demo_report.STATE / "results" / "review-test.html").exists())
