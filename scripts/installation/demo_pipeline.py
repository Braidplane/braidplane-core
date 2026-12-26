"""Provision, reconcile and execute through the local Core HTTP API."""

import json
import re
import secrets
import ssl
import time
from http.cookiejar import MozillaCookieJar
from urllib import error, request

from .demo import ASSETS, STATE

ORG = "/organizations/demo"
PROJECT = ORG + "/projects/review"
PIPELINE = PROJECT + "/pipelines/settlement"
ENV = PROJECT + "/environments/dev"
TARGET = ENV + "/pipelines/settlement"
SOURCES = ORG + "/data-sources"
QUERIES = SOURCES + "/settlement/queries"
OPERATIONS = ("compare-lines", "write-comparisons", "write-totals")


class Core:
    def __init__(self, demo):
        self.base = f"https://127.0.0.1:{demo.port(8443)}/api"
        context = ssl.create_default_context(cafile=str(STATE / "certificates/ca.pem"))
        self.jar = MozillaCookieJar(str(STATE / "session"))
        if (STATE / "session").exists():
            self.jar.load(ignore_discard=True)
        self.http = request.build_opener(
            request.ProxyHandler({}), request.HTTPCookieProcessor(self.jar), request.HTTPSHandler(context=context)
        )
        self.headers = {"Content-Type": "application/json", "X-Demo-Key": demo.info["key"]}
        if self.jar and self.call("/users/profile", optional_session=True) is not None:
            return
        self.call("/sessions", {"email": "owner@demo.test", "password": demo.info["owner"]})
        self.call("/users/profile")

    def call(self, path, body=None, method=None, optional_session=False):
        data = None if body is None else json.dumps(body).encode()
        req = request.Request(self.base + path, data, self.headers, method=method)
        try:
            with self.http.open(req, timeout=30) as response:
                if token := response.headers.get("X-CSRF-Token"):
                    self.headers["X-CSRF-Token"] = token
                if response.headers.get("Set-Cookie"):
                    self.jar.save(ignore_discard=True)
                return json.loads(response.read() or b"{}")
        except error.HTTPError as exc:
            if optional_session and exc.code == 401:
                return None
            message = f"{req.get_method()} {path} returned {exc.code}"
            try:
                payload = json.loads(exc.read())
            except ValueError:
                payload = None
            reason = payload.get("error") if isinstance(payload, dict) else None
            if isinstance(reason, dict):
                message += f": {reason.get('message', '')} {reason.get('detailed_error', '')}"
            raise ValueError(message.strip()) from exc

    def setup(self, demo):
        for path, name in ((ORG, "Demo"), (PROJECT, "Review")):
            parent, slug = path.rsplit("/", 1)
            existing = self.call(parent)[parent.split("/")[-1]]
            if any(item["slug"] == slug for item in existing):
                continue
            if self.call(parent, {"name": name, "slug": slug})["slug"] != slug:
                raise ValueError("unexpected organization or project")
        sources = {s["slug"]: s for s in self.call(SOURCES)["data_sources"]}
        for slug, kind, config, credentials in (
            (
                "recipe",
                "git",
                {"repo_url": "https://git.test/demo.git", "default_branch": "main"},
                {"auth_type": "https", "username": "demo", "token": secrets.token_hex(24)},
            ),
            (
                "settlement",
                "postgres",
                {"host": "database", "port": 5432, "database": "settlement", "ssl_mode": "verify-full"},
                {"username": "settlement", "password": demo.info["password"]},
            ),
        ):
            if slug not in sources:
                self.call(
                    SOURCES,
                    {
                        "name": slug.title(),
                        "slug": slug,
                        "type": kind,
                        "read_only": False,
                        "config": dict(config, allow_private_hosts=True),
                        "credentials": credentials,
                    },
                )
            if not sources.get(slug, {}).get("is_active"):
                self.call(SOURCES + "/" + slug + "/test-connection", {})
        saved = {q["slug"]: q for q in self.call(QUERIES)["queries"]}
        for slug in OPERATIONS:
            statement = {"type": "postgres", "sql": (ASSETS / (slug + ".sql")).read_text().strip()}
            if slug not in saved:
                self.call(QUERIES, {"name": slug, "slug": slug, "query_statement": statement})
            elif saved[slug]["query_statement"]["sql"] != statement["sql"]:
                raise ValueError(f"saved query {slug} changed, clean up before retrying")
        if not self.call(PROJECT).get("pipeline_backend"):
            self.call(
                PROJECT + "/pipeline-backend",
                {
                    "data_source_slug": "recipe",
                    "mode": "adopt_existing",
                    "tracked_branch": "main",
                    "pipeline_dir": "pipelines",
                },
                "PUT",
            )

    def deploy(self, demo):
        # adopt_existing reconciles the only Git commit when the backend is attached.
        pipeline = self.call(PIPELINE)
        commit = demo.compose("exec", "-T", "repository", "git", "-C", "/tmp/repo", "rev-parse", "HEAD")
        actual = demo.compose(
            "exec", "-T", "repository", "git", "-C", "/tmp/repo", "show", "HEAD:pipelines/settlement.pipeline.yaml"
        )
        if actual != (ASSETS / "settlement.pipeline.yaml").read_text().strip():
            raise ValueError("Git pipeline differs from the packaged recipe")
        if (
            pipeline["last_applied_commit"] != commit
            or pipeline["source_ref"] != "refs/heads/main"
            or pipeline["source_path"] != "pipelines/settlement.pipeline.yaml"
            or pipeline["sync_status"] != "synced"
        ):
            raise ValueError("Core did not import the packaged Git commit")
        version = pipeline["current_version_spec_hash"]
        if not re.fullmatch("[a-f0-9]{64}", version):
            raise ValueError("missing version hash")
        binding = PIPELINE + "/environments/dev/data-source-bindings/settlement"
        bindings = self.call(ENV + "/data-source-bindings")["data_source_bindings"]
        if not bindings:
            # First apply registers the logical source for binding. Reruns only
            # need the checked immutable version and its existing binding.
            path = PROJECT + "/pipelines:reconcile"
            preview = self.call(path, {"pipeline_slugs": ["settlement"], "dry_run": True})
            source = preview["source"]
            if (
                preview.get("failures")
                or source["commit"] != commit
                or source["ref"] != "refs/heads/main"
                or source["data_source_slug"] != "recipe"
            ):
                raise ValueError("Git preview did not resolve the recipe")
            expected = {key: source[key] for key in ("commit", "ref", "repo", "data_source_slug")}
            applied = self.call(
                path, {"pipeline_slugs": ["settlement"], "dry_run": False, "expected_source": expected}
            )
            if (
                applied.get("failures")
                or len(applied["synced"]) != 1
                or applied["synced"][0]["spec_hash"] != version
            ):
                raise ValueError("Git apply did not select the recipe version")
            self.call(
                binding, {"data_source_slug": "settlement", "protected_environment_confirmation": "dev"}, "PUT"
            )
        elif len(bindings) != 1 or any(
            bindings[0][field] != "settlement"
            for field in ("data_source_ref_slug", "data_source_slug", "pipeline_slug")
        ):
            raise ValueError("unexpected settlement binding")
        validation = self.call(TARGET + ":revalidate", method="POST")
        if not validation["valid"]:
            raise ValueError(f"pipeline validation failed: {validation['diagnostics']}")
        preview = self.call(TARGET + "/deployment:preview", {"spec_hash": version})
        if preview["candidate_spec_hash"] != version or not preview["preview_digest"]:
            raise ValueError("deployment preview did not verify the imported version")
        if preview.get("current_spec_hash") != version:
            payload = {
                "spec_hash": version,
                "expected_revision": preview["deployment_revision"],
                "preview_digest": preview["preview_digest"],
                "protected_environment_confirmation": "dev",
            }
            if preview.get("current_spec_hash"):
                payload["expected_current_spec_hash"] = preview["current_spec_hash"]
            deployed = self.call(TARGET + ":deploy", payload)
            if deployed["current_version_spec_hash"] != version:
                raise ValueError("unexpected deployed version")
        return version

    def run(self, run_id, version):
        record = self.call(TARGET + ":execute", {"run_slug": run_id, "protected_environment_confirmation": "dev"})
        deadline = time.monotonic() + 120
        while True:
            meta = record["metadata"]
            if meta["run_slug"] != run_id or meta["pipeline_version_spec_hash"] != version:
                raise ValueError("unexpected run or version")
            if meta["status"] == "succeeded":
                return record
            if meta["status"] not in ("queued", "running") or time.monotonic() > deadline:
                raise ValueError(f"run {run_id} {meta['status']}: {record['timeline'].get('failure')}")
            time.sleep(0.5)
            record = self.call(ENV + "/runs/" + run_id)


def execute(demo, reset):
    core = Core(demo)
    previous = demo.sql("SELECT run_id, spec_hash FROM demo_run;")
    resume = None
    if previous:
        run_id, recorded_version = previous.split("|")
        if not re.fullmatch("review-[0-9a-f]{20}", run_id):
            raise ValueError("unrecognized previous run")
        # Core can return 403 for an unknown run. Check existence in this
        # isolated stack without interpreting an authorization failure as absence.
        if demo.operator_exists(f"SELECT 1 FROM pipeline_runs WHERE run_slug = '{run_id}'"):
            old = core.call(ENV + "/runs/" + run_id)
            if old["metadata"]["status"] not in ("failed", "canceled", "succeeded"):
                raise ValueError(f"run {run_id} is still active, retry later")
        else:
            resume = (run_id, recorded_version)
    core.setup(demo)
    version = core.deploy(demo)
    if resume:
        # A late submission and its retry share Core's unique environment/run key.
        # Leave both reports intact until the original attempt reaches a terminal state.
        run_id, recorded_version = resume
        if recorded_version != version:
            raise ValueError("Cannot resume the interrupted submission on a different version")
        if not reset:
            return submit(demo, core, run_id, version)
        core.run(run_id, version)
    if reset:
        demo.sql((ASSETS / "seed.sql").read_text())
    run_id = "review-" + secrets.token_hex(10)
    demo.sql(
        "BEGIN; TRUNCATE demo_run, settlement_comparisons, settlement_totals; "
        f"INSERT INTO demo_run VALUES ('{run_id}', '{version}'); COMMIT;"
    )
    return submit(demo, core, run_id, version)


def submit(demo, core, run_id, version):
    print("Run", run_id, flush=True)
    from . import demo_report

    demo_report.publish_progress(demo, run_id)
    try:
        record = core.run(run_id, version)
    except ValueError:
        record = None
        try:
            record = core.call(ENV + "/runs/" + run_id)
        except (KeyError, TypeError, ValueError):
            record = None
        if (
            isinstance(record, dict)
            and isinstance(record.get("metadata"), dict)
            and record["metadata"].get("status") == "failed"
        ):
            version_record = None
            try:
                version_record = core.call(PIPELINE + "/versions/" + version)
            except (KeyError, TypeError, ValueError):
                version_record = None
            try:
                demo_report.publish_failure(demo, record, version_record, run_id, version)
            except Exception:
                pass
        else:
            try:
                demo_report.publish_unavailable(demo, preserve=False)
            except Exception:
                pass
        raise
    try:
        version_record = core.call(PIPELINE + "/versions/" + version)
        return demo_report.publish(demo, record, version_record)
    except Exception:
        try:
            demo_report.publish_unavailable(demo, preserve=False)
        except Exception:
            pass
        raise
