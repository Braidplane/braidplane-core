import csv
import json
import re
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path
from zipfile import ZipFile

from build import SOURCE, build, endpoint


class Package(unittest.TestCase):
    def test_build_requires_one_target(self):
        with tempfile.TemporaryDirectory() as temp:
            output = Path(temp) / "dist"
            for args in ([], ["--skills-only", "https://core.example.test"]):
                with self.subTest(args=args):
                    result = subprocess.run([sys.executable, SOURCE.parent / "build.py",
                                             *args, output], capture_output=True, text=True)
                    self.assertEqual(result.returncode, 2)
                    self.assertIn("either an HTTPS origin or --skills-only", result.stderr)
                    self.assertFalse(output.exists())

    def test_chatgpt_web(self):
        manifest = json.loads((SOURCE / "plugin.json").read_bytes())
        manifest["name"] = "braidplane-skills"
        name = f"braidplane-{manifest['version']}-skills.zip"
        with tempfile.TemporaryDirectory() as temp:
            standalone = Path(temp) / "web"
            subprocess.run([sys.executable, SOURCE.parent / "build.py",
                            "--skills-only", standalone], check=True)
            self.assertEqual(list(standalone.iterdir()), [standalone / name])
            full = Path(temp) / "full"
            build("https://127.0.0.1:46266", full)
            self.assertEqual((standalone / name).read_bytes(), (full / name).read_bytes())
            with ZipFile(full / name) as archive:
                skills = [f"skills/{skill}/SKILL.md" for skill in
                          ("diagnose-run", "review-change", "verify-run")]
                self.assertCountEqual(archive.namelist(), ["plugin.json", *skills])
                self.assertEqual(json.loads(archive.read("plugin.json")), manifest)
                for skill in skills:
                    self.assertEqual(archive.read(skill), (SOURCE / skill).read_bytes())

    def test_origin(self):
        for origin in ("http://example.test", "https://user:pass@example.test",
                       "https://example.test/", "https://example.test?token=x",
                       "https://example.test#x", "https://example.test:65536",
                       "https://example.test\n", "https://.test"):
            with self.subTest(origin=origin), self.assertRaises(ValueError):
                endpoint(origin)

    def test_permission_selectors(self):
        operations = SOURCE.parents[1] / "service/authorization/operations.csv"
        with operations.open(newline="") as stream:
            selectors = {row["operation"]: row["selectors"] for row in csv.DictReader(stream)}
        for skill, actions in {
            "review-change": ["comparePipelineDeployment"],
            "diagnose-run": ["getPipelineRun"],
            "verify-run": ["getPipelineDeployment", "executePipeline", "getQuery", "executeQuery"],
        }.items():
            text = (SOURCE / "skills" / skill / "SKILL.md").read_text()
            expected = {selector.split("=")[1] for action in actions
                        for selector in selectors[action].split()
                        if selector.startswith(("pipelines:", "queries:")) and "@related_pipeline" not in selector}
            self.assertEqual(set(re.findall(r"target_kind=([a-z_]+)", text)), expected, skill)
            if skill == "verify-run":
                for action in ("getQuery", "executeQuery"):
                    self.assertIn(selectors[action].split("=")[0], text)
                self.assertIn("target_slug=QUERY", text)
                self.assertIn("datasource_slug=SOURCE", text)

    def test_archives(self):
        with tempfile.TemporaryDirectory() as temp:
            output = Path(temp) / "dist"
            origin = "https://core.example.test:8443"
            build(origin, output)
            with self.assertRaises(FileExistsError):
                build(origin, output)
            source = json.loads((SOURCE / "plugin.json").read_bytes())
            skills = [f"skills/{name}/SKILL.md" for name in
                      ("review-change", "diagnose-run", "verify-run")]
            for target, manifest, config, transport in (
                ("portable", "plugin.json", "mcp.json", "streamable-http"),
                ("claude", ".claude-plugin/plugin.json", ".mcp.json", "http"),
            ):
                with ZipFile(output / f"braidplane-{source['version']}-{target}.zip") as archive:
                    self.assertCountEqual(archive.namelist(), [manifest, config, *skills])
                    for name in archive.namelist():
                        path = output / target / "braidplane" / name
                        self.assertEqual(archive.read(name), path.read_bytes())
                    for skill in skills:
                        self.assertEqual(archive.read(skill), (SOURCE / skill).read_bytes())
                        self.assertTrue(archive.read(skill).startswith(
                            f"---\nname: {skill.split('/')[1]}\ndescription: ".encode()))
                    expected = source.copy()
                    if target == "claude":
                        del expected["$schema"]
                    self.assertEqual(json.loads(archive.read(manifest)), expected)
                    servers = json.loads(archive.read(config))["mcpServers"]
                    self.assertEqual(servers, {"braidplane": dict(type=transport,
                                                                 url=origin + "/api/mcp")})
