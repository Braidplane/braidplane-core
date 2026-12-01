import hashlib
import json
import subprocess
import tempfile
from pathlib import Path
from unittest.mock import patch

from scripts.publish_core_candidate import ORAS_IMAGE, publish
from scripts.test_core_release_provenance import context
from scripts.validate_core_candidate import file_hash
from scripts.test_validate_core_candidate import ValidateCoreCandidateTest


class PublishCoreCandidateTest(ValidateCoreCandidateTest):
    def setUp(self):
        super().setUp()
        self.publication_tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.publication_tmp.cleanup)
        self.output = Path(self.publication_tmp.name) / "publication"
        self.checkout = Path(__file__).resolve().parents[1]
        self.env = dict(context(), CORE_RELEASE_PUBLICATION_AUTHORIZED="yes", GITHUB_ACTOR="example", GITHUB_TOKEN="synthetic")
        self.event = {"repository": {"full_name": "Example/core", "visibility": "public"}}

    def test_publish_uses_approved_digests_without_tags(self):
        calls = []
        ci = {"source_sha": "a" * 40, "run_id": 123, "attempt": 1}
        data = (json.dumps(ci, indent=2, sort_keys=True) + "\n").encode()
        (Path(self.publication_tmp.name) / "core-release-ci-admission.json").write_bytes(data)
        approval_path = self.root / "approval.json"
        approval = json.loads(approval_path.read_text())
        approval["ci_admission_sha256"] = hashlib.sha256(data).hexdigest()
        approval_path.write_text(json.dumps(approval))
        env = dict(self.env, RELEASE_SOURCE="a" * 40, GITHUB_SHA="b" * 40, GITHUB_WORKFLOW_SHA="b" * 40,
                   RUNNER_TEMP=self.publication_tmp.name)

        def run(command, **kwargs):
            calls.append((command, kwargs))

        git = ["a" * 40 + "\n", b"", b"1 " + b"d" * 64 + b"\n"]
        with patch("scripts.publish_core_candidate.subprocess.check_output", side_effect=git), \
             patch("scripts.publish_core_candidate.admit", return_value=ci), \
             patch("scripts.publish_core_candidate.subprocess.run", side_effect=run), \
             patch("scripts.publish_core_candidate.require_image_manifest") as inspect, \
             patch("scripts.publish_core_candidate.qualify"), patch("scripts.publish_core_candidate.generate"):
            publish(self.root, file_hash(approval_path), self.checkout, self.output, "123", "1", env, self.event)
        self.assertEqual((self.output / "ci-admission.json").read_bytes(), data)
        copies = [call for call in calls if ORAS_IMAGE in call[0]]
        self.assertEqual(len(copies), 6)
        self.assertEqual(inspect.call_count, 8)
        for call, component in zip(inspect.call_args_list[-2:], ("edge", "postgres")):
            self.assertEqual(call.args[0], self.release["images"][component])
            self.assertNotEqual(call.args[1], Path(calls[0][1]["env"]["DOCKER_CONFIG"]))
        for command, _ in copies:
            self.assertIn("--from-oci-layout", command)
            self.assertTrue(command[-2].startswith("/candidate/oci/"))
            self.assertIn("@sha256:", command[-2])
            self.assertNotIn("@", command[-1])
            self.assertNotIn(":", command[-1])
        entries = [json.loads(line) for line in (self.output / "publication.jsonl").read_text().splitlines()]
        self.assertEqual([entry["status"] for entry in entries], ["attempted", "verified"] * 6)
        definition = json.loads((self.output / "provenance.json").read_text())["buildDefinition"]
        self.assertEqual(definition["resolvedDependencies"][0]["digest"]["gitCommit"], "b" * 40)
        self.assertEqual(definition["internalParameters"]["release"]["source_sha"], "a" * 40)
        self.assertFalse(Path(calls[0][1]["env"]["DOCKER_CONFIG"]).exists())

    def test_private_installer_image_stops_before_qualification(self):
        git = ["a" * 40 + "\n", b"", b"1 " + b"d" * 64 + b"\n"]
        private = subprocess.CalledProcessError(1, ["docker", "buildx"])
        with patch("scripts.publish_core_candidate.subprocess.check_output", side_effect=git), \
             patch("scripts.publish_core_candidate.admit", return_value={}), \
             patch("scripts.publish_core_candidate.subprocess.run"), \
             patch("scripts.publish_core_candidate.require_image_manifest", side_effect=[None] * 6 + [private]), \
             patch("scripts.publish_core_candidate.qualify") as qualify:
            with self.assertRaisesRegex(ValueError, "edge image could not be pulled anonymously"):
                publish(self.root, self.approved, self.checkout, self.output, "123", "1", self.env, self.event)
        qualify.assert_not_called()

    def test_publication_rejects_a_different_ci_receipt_before_registry_writes(self):
        receipt = Path(self.publication_tmp.name) / "core-release-ci-admission.json"
        receipt.write_text(json.dumps({"source_sha": "a" * 40, "run_id": 123, "attempt": 2}, indent=2, sort_keys=True) + "\n")
        approval_path = self.root / "approval.json"
        approval = json.loads(approval_path.read_text())
        approval["ci_admission_sha256"] = hashlib.sha256(b"original approved CI receipt").hexdigest()
        approval_path.write_text(json.dumps(approval))
        env = dict(self.env, RELEASE_SOURCE="a" * 40, GITHUB_SHA="b" * 40, GITHUB_WORKFLOW_SHA="b" * 40,
                   RUNNER_TEMP=self.publication_tmp.name)
        git = ["a" * 40 + "\n", b"", b"1 " + b"d" * 64 + b"\n"]
        with patch("scripts.publish_core_candidate.subprocess.check_output", side_effect=git), \
             patch("scripts.publish_core_candidate.admit", return_value=json.loads(receipt.read_text())), \
             patch("scripts.publish_core_candidate.subprocess.run") as run, \
             self.assertRaisesRegex(ValueError, "CI admission differs"):
            publish(self.root, file_hash(approval_path), self.checkout, self.output, "123", "2", env, self.event)
        run.assert_not_called()

    def test_bad_approval_stops_before_registry_actions(self):
        with patch("scripts.publish_core_candidate.subprocess.check_output", side_effect=["a" * 40 + "\n", b""]), \
             patch("scripts.publish_core_candidate.subprocess.run") as run:
            with self.assertRaisesRegex(ValueError, "approved digest"):
                publish(self.root, "0" * 64, self.checkout, self.output, "123", "1", self.env, self.event)
            run.assert_not_called()
            self.assertFalse(self.output.exists())

    def test_changed_signing_manifest_stops_before_registry_actions(self):
        self.release["images"]["backend"] = "ghcr.io/example/core-backend@sha256:" + "f" * 64
        (self.root / "release.json").write_text(json.dumps(self.release))
        with patch("scripts.publish_core_candidate.subprocess.check_output", side_effect=["a" * 40 + "\n", b""]), \
             patch("scripts.publish_core_candidate.subprocess.run") as run:
            with self.assertRaisesRegex(ValueError, "manifest differs"):
                publish(self.root, self.approved, self.checkout, self.output, "123", "1", self.env, self.event)
            run.assert_not_called()
            self.assertFalse(self.output.exists())

    def test_failed_copy_retains_completed_images_and_cleans_credentials(self):
        calls = []

        def run(command, **kwargs):
            calls.append((command, kwargs))
            if ORAS_IMAGE in command and len([call for call in calls if ORAS_IMAGE in call[0]]) == 2:
                raise subprocess.CalledProcessError(1, command)

        git = ["a" * 40 + "\n", b"", b"1 " + b"d" * 64 + b"\n"]
        with patch("scripts.publish_core_candidate.subprocess.check_output", side_effect=git), \
             patch("scripts.publish_core_candidate.admit", return_value={}), \
             patch("scripts.publish_core_candidate.subprocess.run", side_effect=run), \
             patch("scripts.publish_core_candidate.require_image_manifest"):
            with self.assertRaises(subprocess.CalledProcessError):
                publish(self.root, self.approved, self.checkout, self.output, "123", "1", self.env, self.event)
        entries = [json.loads(line) for line in (self.output / "publication.jsonl").read_text().splitlines()]
        self.assertEqual([entry["status"] for entry in entries], ["attempted", "verified", "attempted"])
        self.assertFalse(Path(calls[0][1]["env"]["DOCKER_CONFIG"]).exists())

    def test_no_authorization_stops_before_any_work(self):
        self.env.pop("CORE_RELEASE_PUBLICATION_AUTHORIZED")
        with patch("scripts.publish_core_candidate.subprocess.check_output") as check:
            with self.assertRaisesRegex(ValueError, "authorization"):
                publish(self.root, self.approved, self.checkout, self.output, "123", "1", self.env, self.event)
            check.assert_not_called()
