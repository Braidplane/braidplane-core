import json
import os
from pathlib import Path
import shutil
import subprocess
import tempfile
import unittest

ROOT = Path(__file__).resolve().parents[1]


class RuntimeSuiteTest(unittest.TestCase):
    def test_suites_are_separate_and_failure_still_cleans_up(self):
        for suite, failed in (("browser", ""), ("bruno", ""), ("bruno", "bruno-ci")):
            with self.subTest(suite=suite, failed=failed), tempfile.TemporaryDirectory() as directory:
                root = Path(directory)
                (root / "scripts").mkdir()
                (root / "bin").mkdir()
                calls = root / "calls"
                commands = {
                    "docker": 'echo "docker $*" >> "$CALLS"; '
                              'if [[ "$1" = run ]]; then echo fixture-id; fi; '
                              'if [[ " $* " = *" up "* ]]; then echo "bind ${HUBSPOT_MOCK_PORT:-}" >> "$CALLS"; fi; '
                              'if [[ " $* " = *" port hubspot-connector-test 8080 " ]]; then echo "127.0.0.1:49123"; fi; '
                              'if [[ " $* " = *" port stripe-connector-test 12111 " ]]; then echo "127.0.0.1:49124"; fi',
                    "task": 'echo "task $*" >> "$CALLS"; '
                            'echo "stripe $STRIPE_MOCK_PORT $GOFLAGS" >> "$CALLS"; '
                            'echo "hubspot $HUBSPOT_BASE_URL $HUBSPOT_OAUTH_BASE_URL" >> "$CALLS"; '
                            'if [[ "$1" = "$FAILED_TASK" ]]; then exit 42; fi',
                    "ssh-keygen": 'touch "$PWD/.worktree/ci-git-key"; echo synthetic-public-key > "$PWD/.worktree/ci-git-key.pub"',
                    "ssh-keyscan": 'echo synthetic-host-key',
                    "curl": 'test -f .worktree/community/keys.env',
                }
                for name, body in commands.items():
                    path = root / "bin" / name
                    path.write_text("#!/bin/bash\n" + body + "\n")
                    path.chmod(0o755)
                for name in ("go-toolchain.sh", "node-toolchain.sh"):
                    (root / "scripts" / name).write_text('#!/bin/bash\necho "toolchain $*" >> "$CALLS"\n')
                shutil.copyfile(ROOT / "scripts/ci-bruno-query-failures.py", root / "scripts/ci-bruno-query-failures.py")
                trace = "a" * 32
                events = [
                    {"trace_id": "b" * 32, "braidplane.method": "postgres/queries.Repository.Create",
                     "error.type": "unrelated_failure", "error.sqlstate": "23505"},
                    {"trace_id": trace, "braidplane.method": "postgres/queries.Repository.Create",
                     "error.type": "database_error", "error.category": "database_error", "error.sqlstate": "40001", "msg": "synthetic private data"},
                    {"trace_id": trace, "braidplane.method": "service/queriessvc.Service.Create",
                     "error.type": "database_error", "error.sqlstate": "invalid state"},
                    {"trace_id": trace, "braidplane.event": "http.request.completed", "http.method": "POST",
                     "http.route": "/api/organizations/:slug/data-sources/:ds_slug/queries", "http.status_code": 500,
                     "error.type": "INTERNAL_ERROR", "authorization": "synthetic private data"},
                ]
                fixture_log = "[" * 2000 + "\n" + "\n".join(json.dumps(event) for event in events)
                (root / "scripts/dev.py").write_text(
                    'from pathlib import Path\nimport time\n'
                    'p=Path(".worktree/community"); p.mkdir(parents=True)\n'
                    f'(p/"api.log").write_text({fixture_log!r})\n'
                    '(p/"keys.env").write_text("ENCRYPTION_KEY_HEX=synthetic\\nEXECUTION_REQUEST_KEY_HEX=synthetic\\n")\n'
                    'while True: time.sleep(1)\n')
                result = subprocess.run(["bash", str(ROOT / "scripts/ci-runtime.sh"), suite],
                    cwd=root, env=os.environ | {"CI": "true", "GOFLAGS": "-p=1", "CI_GIT_IMAGE": "synthetic-fixture",
                        "CI_PLAYWRIGHT_IMAGE": "synthetic-browser",
                        "CALLS": str(calls), "FAILED_TASK": failed,
                        "PATH": f'{root / "bin"}:{os.environ["PATH"]}'},
                    capture_output=True, text=True, timeout=15)
                self.assertEqual(result.returncode, 42 if failed else 0, result.stderr)
                if failed:
                    self.assertIn('Bruno query creation failure:', result.stderr)
                    self.assertIn('"method": "postgres/queries.Repository.Create"', result.stderr)
                    self.assertIn('"error.category": "database_error"', result.stderr)
                    self.assertIn('"error.sqlstate": "40001"', result.stderr)
                    self.assertNotIn('23505', result.stderr)
                    self.assertNotIn('invalid state', result.stderr)
                    self.assertNotIn('unrelated_failure', result.stderr)
                    self.assertNotIn('synthetic private data', result.stderr)
                    self.assertNotIn(trace, result.stderr)
                else:
                    self.assertNotIn('Bruno query creation failure:', result.stderr)
                commands = calls.read_text()
                self.assertIn("down --volumes --remove-orphans", commands)
                if suite == "browser":
                    self.assertIn("run-server --host 127.0.0.1", commands)
                    self.assertIn("run test:e2e", commands)
                    self.assertNotIn("task bruno-ci", commands)
                    self.assertNotIn("mysql-connector-test", commands)
                else:
                    self.assertIn("task bruno-ci", commands)
                    self.assertIn("task test-bruno", commands)
                    self.assertNotIn("run test:e2e", commands)
                    self.assertIn("mysql-connector-test", commands)
                    self.assertIn("stripe 49124 -p=1 -tags=stripe_bruno", commands)
                    self.assertIn("bind 127.0.0.1:0", commands)
                    self.assertIn("port hubspot-connector-test 8080", commands)
                    self.assertIn("hubspot http://127.0.0.1:49123 http://localhost:49123", commands)
