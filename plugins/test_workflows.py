"""Run packaged CLI examples against an isolated loopback API double."""

import json
import shlex
import subprocess
import tempfile
import threading
import unittest
from http.server import BaseHTTPRequestHandler, HTTPServer
from pathlib import Path
from urllib.parse import urlsplit

from build import SOURCE

CLI = SOURCE.parents[1] / "out/braidplane"
ORG = "/api/organizations/acme"
PROJECT = ORG + "/projects/data"
ENV = PROJECT + "/environments/dev"
PIPE = ENV + "/pipelines/sync"
SCOPE = dict(organization_slug="acme", project_slug="data",
             environment_slug="dev", pipeline_slug="sync")


class Workflow(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.home = Path(temp.name)
        self.routes = {}
        self.calls = []
        routes, calls = self.routes, self.calls

        class Handler(BaseHTTPRequestHandler):
            def log_message(self, *args):
                pass

            def do_GET(self):
                path = urlsplit(self.path).path
                body = self.rfile.read(int(self.headers.get("Content-Length", 0)))
                calls.append((self.command, path, json.loads(body or b"null")))
                status, result = routes.get((self.command, path), (404, {}))
                self.send_response(status)
                self.send_header("Content-Type", "application/json")
                self.end_headers()
                self.wfile.write(json.dumps(result).encode())

            do_POST = do_GET

        server = HTTPServer(("127.0.0.1", 0), Handler)
        self.addCleanup(server.server_close)
        threading.Thread(target=server.serve_forever, args=(0.01,), daemon=True).start()
        self.addCleanup(server.shutdown)
        self.server = f"http://127.0.0.1:{server.server_port}/api"

    def cli(self, args, failure=False):
        result = subprocess.run([CLI, *args, "--org", "acme", "--server-url", self.server],
                                cwd=self.home, capture_output=True, text=True, timeout=10,
                                env={"HOME": str(self.home), "BRAIDPLANE_API_KEY": "xto_synthetic"})
        self.assertEqual(result.returncode != 0, failure, (self.calls, result))
        return result.stdout

    def example(self, skill, index=0, failure=False):
        text = (SOURCE / "skills" / skill / "SKILL.md").read_text()
        line = [line for line in text.splitlines() if line.startswith("braidplane ")][index]
        values = dict(PIPELINE="sync", PROJECT="data", ENV="dev", FILE="candidate.json",
                      RUN="attempt-2", QUERY="check-sync", SOURCE="warehouse")
        args = shlex.split(line)
        self.assertEqual(args[0], "braidplane")
        start = args.index("--server-url")
        self.assertEqual(args[start:start+4], ["--server-url", "SERVER", "--org", "ORG"])
        del args[start:start+4]
        return self.cli([values.get(arg, arg) for arg in args[1:]], failure)

    def test_review(self):
        self.routes["GET", ORG] = 200, dict(slug="acme")
        self.routes["GET", ORG + "/projects"] = 200, dict(
            projects=[dict(slug="data-old"), dict(slug="data")], has_more=False)
        self.routes["GET", PROJECT + "/environments"] = 200, dict(
            project_environments=[dict(environment_slug="prod", is_default=True),
                                  dict(environment_slug="dev")], has_more=False)
        self.assertIn("acme", self.cli(["organization", "get"]))
        projects = json.loads(self.cli(["project", "list"]))["projects"]
        self.assertEqual([p["slug"] for p in projects], ["data-old", "data"])
        self.assertIn("dev", self.cli(["project-environment", "list", "--project", "data"]))
        spec = dict(metadata=dict(slug="sync", name="Sync"), steps=[dict(
            slug="fetch", kind="query", query=dict(data_source_ref="db",
            operation_type="sql", operation_ref="list-users"))])
        (self.home / "candidate.json").write_text(json.dumps(spec))
        key = ("POST", PIPE + "/deployment:compare")
        self.routes[key] = 200, dict(**SCOPE, deployment_revision=3,
            baseline_spec_hash="deployed-hash", candidate_spec_hash="candidate-hash",
            severity="breaking", findings=[dict(severity="breaking", message="email removed")])
        output = self.example("review-change", failure=True)
        for evidence in ("acme/data/dev/sync", "revision 3", "deployed-hash",
                         "candidate-hash", "breaking", "email removed"):
            self.assertIn(evidence, output)
        self.assertEqual(self.calls[-1][2]["metadata"]["slug"], "sync")
        del self.routes[key]
        self.assertEqual(self.example("review-change", failure=True), "")
        self.assertEqual([call[:2] for call in self.calls[3:]], [key, key])

    def test_diagnose(self):
        snapshots = [dict(step=step, kind="sink", input=dict(
            organization_slug="acme", environment_slug="dev", parameter_keys=[],
            sink_delivery_outcome=outcome, sink_effect_state=state))
            for step, outcome, state in [("store", "confirmed", "succeeded"),
                                         ("notify", "unknown", "in_progress")]]
        run = dict(run_slug="attempt-2", pipeline_slug="sync", status="failed")
        key = ("GET", ENV + "/runs/attempt-2")
        self.routes[key] = 200, dict(
            metadata=dict(**run, pipeline_version_spec_hash="deployed-hash", step_slug="notify"),
            timeline=dict(**run, snapshots=snapshots, events=[]))
        result = json.loads(self.example("diagnose-run"))
        self.assertEqual(result["metadata"]["run_slug"], "attempt-2")
        self.assertEqual([s["input"]["sink_delivery_outcome"]
                          for s in result["timeline"]["snapshots"]], ["confirmed", "unknown"])
        self.assertEqual(self.calls, [(*key, None)])

    def test_verify(self):
        deployment = ("GET", PIPE + "/deployment")
        bindings = ("GET", ENV + "/data-source-bindings")
        saved = ("GET", ORG + "/data-sources/warehouse/queries/check-sync")
        self.routes[deployment] = 200, dict(
            **SCOPE, revision=3, current_version_spec_hash="deployed-hash")
        self.routes[bindings] = 200, dict(has_more=False, data_source_bindings=[dict(
            pipeline_slug="sync", data_source_ref_slug="sink", environment_slug="dev",
            data_source_slug="warehouse", data_source_active=True)])
        self.routes[saved] = 200, dict(
            slug="check-sync", data_source_slug="warehouse", parameters=[],
            query_statement=dict(type="postgres", sql="SELECT run_slug, sku, quantity FROM inventory"),
            row_limit=10, timeout_seconds=5)
        run = dict(run_slug="attempt-2", pipeline_slug="sync",
                   pipeline_version_spec_hash="deployed-hash")
        start = ("POST", PIPE + ":execute")
        self.routes[start] = 202, dict(metadata=dict(**run, status="queued"))
        attempt = ("GET", ENV + "/runs/attempt-2")
        self.routes[attempt] = 200, dict(
            metadata=dict(**run, status="succeeded"))
        read = ("POST", saved[1] + "/execute")
        rows = [dict(run_slug="attempt-2", sku="ALPHA", quantity=2)]
        self.routes[read] = 200, dict(result_type="sql", type="postgres", success=True,
            duration_ms=1, payload=dict(rows=rows, row_count=1, column_names=list(rows[0])))

        def inspect(index):
            return json.loads(self.example("verify-run", index))

        approved, bound, query = inspect(0), inspect(1), inspect(2)
        self.assertEqual(approved["revision"], 3)
        self.assertEqual(bound["data_source_bindings"][0]["data_source_slug"], query["data_source_slug"])
        self.assertEqual(query["row_limit"], 10)
        self.assertEqual((inspect(0), inspect(1)), (approved, bound))
        self.assertIn("attempt-2", self.example("verify-run", 3))
        self.assertEqual(self.calls[-1][2]["run_slug"], "attempt-2")
        result = inspect(4)["metadata"]
        self.assertEqual(result["pipeline_version_spec_hash"], "deployed-hash")
        self.assertEqual(result["status"], "succeeded")
        self.assertEqual((inspect(1), inspect(2)), (bound, query))
        self.assertEqual(inspect(5)["payload"]["rows"], rows)
        self.assertEqual([c[:2] for c in self.calls], [
            deployment, bindings, saved, deployment, bindings, start, attempt, bindings, saved, read])
