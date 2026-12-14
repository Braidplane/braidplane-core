"""Hermetic coverage for the demo's run evidence and ownership checks."""

import json
import tempfile
import unittest
from pathlib import Path
from unittest.mock import Mock, patch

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
        runtime.sql.return_value = "review-" + "0" * 20
        with patch.object(demo_pipeline, "Core") as core:
            core.return_value.call.return_value = {"metadata": {"status": "running"}}
            with self.assertRaisesRegex(ValueError, "still active"):
                demo_pipeline.execute(runtime, True)
        runtime.sql.assert_called_once_with("SELECT run_id FROM demo_run;")

    def test_cleanup_refuses_jobs_that_outlive_the_launcher(self):
        with tempfile.TemporaryDirectory() as tmp, patch.object(demo, "STATE", Path(tmp)):
            (demo.STATE / "bootstrapped").touch()
            runtime = Mock()
            runtime.compose.side_effect = ["database\nworker", "t"]
            with self.assertRaisesRegex(ValueError, "still be active"):
                demo.Demo.clean(runtime)
            self.assertEqual([call.args[0] for call in runtime.compose.call_args_list], ["ps", "exec"])
            self.assertTrue((demo.STATE / "bootstrapped").exists())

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
