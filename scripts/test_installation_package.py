import hashlib
import json
import os
import shutil
from pathlib import Path
import subprocess
import sys
import tarfile
import tempfile
import unittest

from scripts.installation.package import package
from scripts.test_installation_release import manifest


class InstallationPackageTest(unittest.TestCase):
    def test_server_notice_on_each_platform(self):
        current = Path(__file__).resolve().parents[1]
        name = "postgresql.COPYRIGHT"
        expected = (current / "scripts/installation" / name).read_bytes()
        for arch in ("amd64", "arm64"):
            with self.subTest(arch=arch), tempfile.TemporaryDirectory() as directory:
                root = Path(directory)
                release = root / "release.json"
                release.write_text(json.dumps(dict(manifest(), platform=f"linux/{arch}")))
                output = root / "bundle.tar.gz"
                notice = root / "scripts/installation" / name
                notice.parent.mkdir(parents=True)
                with self.assertRaises(FileNotFoundError) as missing:
                    package(release, output, checkout=root)
                self.assertEqual(missing.exception.filename, str(notice))
                notice.write_bytes(expected.replace(b"1996-2026", b"1996-2025"))
                with self.assertRaisesRegex(ValueError, "server COPYRIGHT"):
                    package(release, output, checkout=root)
                self.assertFalse(output.exists())
                package(release, output)
                prefix = f"braidplane-{manifest()['version']}-linux-{arch}/"
                with tarfile.open(output) as bundle:
                    self.assertEqual(bundle.extractfile(prefix + "scripts/installation/" + name).read(), expected)
                    checksums = bundle.extractfile(prefix + "SHA256SUMS").read().decode().splitlines()
                    self.assertIn(f"{hashlib.sha256(expected).hexdigest()}  scripts/installation/{name}", checksums)
                    for other in ("LICENSE", "NOTICE"):
                        self.assertEqual(bundle.extractfile(prefix + other).read(), (current / other).read_bytes())

    def test_release_notes_and_input_receipt_are_part_of_the_archive_identity(self):
        from scripts.verify_core_release import check_archive_manifest
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            release = root / "release.json"
            release.write_text(json.dumps(manifest()))
            metadata = {"release-plan.json": b"{}", "release-inputs.json": b"{}", "CHANGELOG.md": b"Synthetic notes"}
            first, second = root / "first.tar.gz", root / "second.tar.gz"
            self.assertEqual(package(release, first, metadata), package(release, second, metadata))
            check_archive_manifest(first, manifest(), metadata)
            metadata["CHANGELOG.md"] += b" changed"
            with self.assertRaisesRegex(ValueError, "archive metadata"):
                check_archive_manifest(first, manifest(), metadata)

    def test_archive_binds_postgres_predecessor_and_installer_recipe(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            release = root / "release.json"
            release.write_text(json.dumps(manifest()))
            archive = root / "release.tar.gz"
            predecessor = "docker.io/library/postgres@sha256:" + "d" * 64
            package(release, archive, postgres_predecessors=[predecessor])
            with tarfile.open(archive) as bundle:
                prefix = f"{manifest()['version']}-linux-amd64"
                self.assertEqual(bundle.extractfile(f"braidplane-{prefix}/postgres-previous-images").read(),
                                 (predecessor + "\n").encode())
                self.assertEqual(bundle.extractfile(f"braidplane-{prefix}/installer-images.Dockerfile").read(),
                                 (Path(__file__).resolve().parents[1] / "docker/installer-images.Dockerfile").read_bytes())

    def test_archive_uses_installation_files_from_candidate_checkout(self):
        with tempfile.TemporaryDirectory() as directory:
            candidate = Path(directory)
            current = Path(__file__).resolve().parents[1]
            shutil.copytree(current / "scripts/installation", candidate / "scripts/installation")
            for name in ("LICENSE", "NOTICE", "scripts/self-hosted-runtime-grants.sql"):
                shutil.copyfile(current / name, candidate / name)
            for ext in ("js", "css"):
                asset = Path(f"frontend/assets/{ext}/settlement-review.{ext}")
                (candidate / asset).parent.mkdir(parents=True)
                shutil.copyfile(current / asset, candidate / asset)
            (candidate / "scripts/installation/INSTALL.md").write_bytes(b"Candidate instructions")
            release = candidate / "release.json"
            release.write_text(json.dumps(manifest()))
            output = candidate / "bundle.tar.gz"
            package(release, output, checkout=candidate)
            with tarfile.open(output) as archive:
                install = next(member for member in archive.getmembers() if member.name.endswith("/INSTALL.md"))
                self.assertEqual(archive.extractfile(install).read(), b"Candidate instructions")

    def test_deterministic_archive_checksums_and_checkout_independent_preparation(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            release = root / "release.json"
            release.write_text(json.dumps(manifest()))
            first, second = root / "first.tar.gz", root / "second.tar.gz"
            digest = package(release, first)
            self.assertEqual(digest, package(release, second))
            self.assertEqual(first.read_bytes(), second.read_bytes())
            original = first.read_bytes()
            with self.assertRaises(FileExistsError):
                package(release, first)
            self.assertEqual(first.read_bytes(), original)
            extracted = root / "extracted"
            with tarfile.open(first) as archive:
                for member in archive.getmembers():
                    self.assertTrue(member.isfile())
                    self.assertEqual(member.mtime, 0)
                    self.assertNotIn("..", Path(member.name).parts)
                    self.assertFalse(member.name.endswith((".env", ".key", ".go")))
                archive.extractall(extracted, filter="data")
            bundle = next(extracted.iterdir())
            self.assertEqual(json.loads((bundle / "first-result/input.json").read_text()), [{"value": 41}])
            self.assertEqual(json.loads((bundle / "first-result/expected.json").read_text()), [{"result": 42}])
            self.assertTrue((bundle / "first-result/first-result.pipeline.json").is_file())
            self.assertTrue((bundle / "first-result/write-operation.json").is_file())
            demo = bundle / "scripts/installation/settlement"
            self.assertTrue((demo / "seed.sql").is_file())
            for asset in ("settlement-review.js", "settlement-review.css"):
                self.assertTrue((demo / asset).is_file())
            self.assertFalse((demo / "tests").exists())
            self.assertFalse((demo / "expected.json").exists())
            entries = (bundle / "SHA256SUMS").read_text().splitlines()
            for line in entries:
                expected, name = line.split("  ", 1)
                self.assertEqual(hashlib.sha256((bundle / name).read_bytes()).hexdigest(), expected)
            self.assertEqual(len(entries), len([p for p in bundle.rglob("*") if p.is_file()]) - 1)
            certs = root / "tls"
            certs.mkdir()
            for name in ("ca.pem", "database.pem", "database.key", "edge.pem", "edge.key"):
                (certs / name).write_text("synthetic fixture")
            target = root / "customer"
            result = subprocess.run([sys.executable, "-m", "scripts.installation.prepare", str(target),
                                     "release.json", "app.customer.test", "192.168.1.20", "mail.customer.test:587",
                                     "recovery@customer.test", str(certs)], cwd=bundle,
                                    env={"PATH": os.environ["PATH"], "PYTHONPATH": "", "PYTHONNOUSERSITE": "1"},
                                    capture_output=True, text=True)
            self.assertEqual(result.returncode, 0, result.stderr)
            self.assertTrue((target / "runtime.env").is_file())
            self.assertTrue((target / "runtime-grants.sql").is_file())
            status = subprocess.run([sys.executable, "-m", "scripts.installation.lifecycle", "--help"],
                                    cwd=bundle, capture_output=True, text=True)
            self.assertEqual(status.returncode, 0, status.stderr)
            for module in ("backup", "restore_probe", "restore"):
                help_result = subprocess.run([sys.executable, "-m", "scripts.installation." + module, "--help"],
                                             cwd=bundle, env={"PATH": os.environ["PATH"], "PYTHONPATH": "", "PYTHONNOUSERSITE": "1"},
                                             capture_output=True, text=True)
                self.assertEqual(help_result.returncode, 0, help_result.stderr)


if __name__ == "__main__":
    unittest.main()
