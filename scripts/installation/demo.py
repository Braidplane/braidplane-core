"""Run or remove the installed, loopback-only Settlement Review."""

import argparse
import fcntl
import hashlib
import json
import os
import secrets
import shutil
import subprocess
import sys
import webbrowser
from pathlib import Path

from .lifecycle import read_inputs
from .preflight import check_runtime, check_tls, openssl
from .prepare import prepare
from .release import read_manifest

ROOT = Path(__file__).resolve().parents[2]
ASSETS = ROOT / "scripts/installation/settlement"
STATE = ROOT / ".settlement-demo"
HOST = "git.test"


def certificates(path):
    openssl(
        "req",
        "-x509",
        "-newkey",
        "ec",
        "-pkeyopt",
        "ec_paramgen_curve:prime256v1",
        "-nodes",
        "-days",
        "30",
        "-subj",
        "/CN=Demo CA",
        "-keyout",
        str(path / "ca.key"),
        "-out",
        str(path / "ca.pem"),
        "-addext",
        "keyUsage=critical,keyCertSign,cRLSign",
        "-addext",
        "basicConstraints=critical,CA:TRUE",
        "-addext",
        "subjectKeyIdentifier=hash",
    )
    for name, san in (("database", "DNS:database"), ("edge", "DNS:git.test,IP:127.0.0.1")):
        (path / "extensions").write_text(
            f"subjectAltName={san}\nbasicConstraints=critical,CA:FALSE\n"
            "keyUsage=critical,digitalSignature\nextendedKeyUsage=serverAuth\nsubjectKeyIdentifier=hash\nauthorityKeyIdentifier=keyid:always\n"
        )
        openssl(
            "req",
            "-newkey",
            "ec",
            "-pkeyopt",
            "ec_paramgen_curve:prime256v1",
            "-nodes",
            "-subj",
            f"/CN={name}",
            "-keyout",
            str(path / f"{name}.key"),
            "-out",
            str(path / "request"),
        )
        openssl(
            "x509",
            "-req",
            "-days",
            "29",
            "-CA",
            str(path / "ca.pem"),
            "-CAkey",
            str(path / "ca.key"),
            "-CAcreateserial",
            "-in",
            str(path / "request"),
            "-extfile",
            str(path / "extensions"),
            "-out",
            str(path / f"{name}.pem"),
        )


def daemon_id():
    return subprocess.check_output(
        ["docker", "info", "--format", "{{.ID}}"], text=True, stderr=subprocess.DEVNULL, timeout=15
    ).strip()


def check_demo_runtime(manifest, environment=None):
    runtime = check_runtime(manifest, environment)
    major = runtime["engine"].split(".", 1)[0]
    if not major.isdigit() or int(major) < 28:
        raise ValueError("Settlement Review requires Docker Engine 28 or newer for loopback port isolation")


def initialize():
    check_demo_runtime(read_manifest(ROOT / "release.json"))
    path = STATE.with_suffix(".init")
    receipt = STATE.with_suffix(".initializing")
    try:
        path.mkdir(mode=0o700)
    except FileExistsError as error:
        raise ValueError(
            f"Unrecognized setup directory {path}. Inspect it and move it aside before retrying."
        ) from error
    # Record ownership before writing any private material.
    pending = path / "owner.json"
    pending.write_text(json.dumps(directory_identity(path)))
    pending.rename(receipt)
    try:
        certificates(path)
        root = path / "demo"
        prepare(
            root,
            ROOT / "release.json",
            HOST,
            "127.0.0.1",
            "unused.test:587",
            "owner@demo.test",
            path,
            api_only=True,
        )
        _, values = read_inputs(root)
        project = "settlement-" + values["BRAIDPLANE_PROJECT_NAME"].split("-")[1]
        password = secrets.token_hex(24)
        with (root / "init.sql").open("a") as out:
            out.write(
                f"CREATE ROLE settlement LOGIN PASSWORD '{password}';\n"
                "CREATE DATABASE settlement OWNER settlement;\n"
            )
        for file in ("config.toml", "executor.toml"):
            config = root / file
            config.write_text(
                config.read_text()
                .replace('profile="self-hosted"', 'profile="local"')
                .replace("allow_private_data_source_hosts=false", "allow_private_data_source_hosts=true")
            )
        shutil.copyfile(ASSETS / "Caddyfile", root / "Caddyfile")
        for file in ("settlement.pipeline.yaml", "git.pl"):
            shutil.copyfile(ASSETS / file, root / file)
            (root / file).chmod(0o644)
        (root / "results").mkdir()
        compose = json.loads((root / "compose.json").read_text())
        compose["name"] = project
        compose["networks"] = {"private": {"internal": True}, "loopback": {}}
        services = compose["services"]
        del services["cli"]
        for service in services.values():
            service["networks"] = ["private"]
            service["restart"] = "no"
            if "healthcheck" in service:
                service["healthcheck"].update(interval="2s", retries=60)
            if "CONFIG_PATH" in service.get("environment", {}):
                service["environment"].update(
                    DEPLOYMENT_PROFILE="local",
                    SSL_CERT_FILE="/etc/braidplane/ca.pem",
                    GIT_SSL_CAINFO="/etc/braidplane/ca.pem",
                )
        services["repository"] = {
            "environment": {
                "GIT_AUTHOR_DATE": "2026-01-01T00:00:00Z",
                "GIT_COMMITTER_DATE": "2026-01-01T00:00:00Z",
            },
            "image": services["api"]["image"],
            "networks": ["private"],
            "read_only": True,
            "tmpfs": ["/tmp:rw,nosuid,nodev,size=16m,mode=1777"],
            "cap_drop": ["ALL"],
            "volumes": ["./git.pl:/git.pl:ro", "./settlement.pipeline.yaml:/pipeline:ro"],
            "entrypoint": ["sh", "-ec"],
            "command": [
                (
                    "git init -q -b main /tmp/repo; cd /tmp/repo; mkdir pipelines; "
                    "cp /pipeline pipelines/settlement.pipeline.yaml; git add pipelines; "
                    "git -c user.email=demo@example.test -c user.name=Demo commit -qm Settlement; exec perl /git.pl"
                )
            ],
        }
        edge = services["edge"]
        key = secrets.token_hex(24)
        edge.update(
            networks={"private": {"aliases": [HOST]}, "loopback": {}},
            ports=["127.0.0.1::8443", "127.0.0.1::8080"],
            environment={"DEMO_KEY": key},
        )
        edge["volumes"].append("./results:/results:ro")
        edge["tmpfs"] = ["/data", "/config"]
        (root / "compose.json").write_text(json.dumps(compose))
        inventory = {
            "project": project,
            "services": sorted(services),
            "volumes": [project + "_database"],
            "networks": [project + "_private", project + "_loopback"],
            "daemon": daemon_id(),
            "directory": str(STATE),
            "password": password,
            "key": key,
            "owner": secrets.token_hex(24) + "aA1!",
            "compose": hashlib.sha256((root / "compose.json").read_bytes()).hexdigest(),
        }
        (root / "inventory.json").write_text(json.dumps(inventory))
        root.rename(STATE)
    finally:
        finish_cleanup(receipt, path)


class Demo:
    def __init__(self):
        if STATE.is_symlink() or not (STATE / "inventory.json").is_file():
            raise ValueError("unrecognized demo directory, refusing to modify it")
        self.info = json.loads((STATE / "inventory.json").read_text())
        manifest, values = read_inputs(STATE)
        self.project = "settlement-" + values["BRAIDPLANE_PROJECT_NAME"].split("-")[1]
        if (
            self.info["daemon"] != daemon_id()
            or self.info["project"] != self.project
            or self.info["directory"] != str(STATE)
            or self.info["compose"] != hashlib.sha256((STATE / "compose.json").read_bytes()).hexdigest()
        ):
            raise ValueError("demo inventory does not match the Docker daemon, directory or Compose project")
        if any(path.is_symlink() for path in STATE.rglob("*")):
            raise ValueError("unexpected link in demo state")
        self.manifest = manifest
        self.env = {k: v for k, v in os.environ.items() if k not in values and not k.startswith("COMPOSE_")}

    def compose(self, *args, data=None):
        cmd = ["docker", "compose", "-p", self.project, "--env-file", "release.env", "-f", "compose.json"]
        result = subprocess.run(
            [*cmd, *args], cwd=STATE, env=self.env, check=False, input=data, capture_output=True, text=True
        )
        if result.returncode:
            if "port is already allocated" in result.stderr or "address already in use" in result.stderr:
                raise ValueError("demo port occupied. Run cleanup and retry for new loopback ports.")
            raise ValueError(
                f"{args[0]} failed for {self.project}. Check Docker, image access, free ports and project logs."
            )
        return result.stdout.strip()

    def sql(self, statement):
        return self.compose(
            "exec",
            "-T",
            "database",
            "psql",
            "-XAtq",
            "-v",
            "ON_ERROR_STOP=1",
            "-U",
            "settlement",
            "-d",
            "settlement",
            data=statement,
        )

    def port(self, number):
        host, port = self.compose("port", "edge", str(number)).split(":")
        if host != "127.0.0.1":
            raise ValueError("expected a loopback port")
        return int(port)

    def start(self):
        if self.manifest != read_manifest(ROOT / "release.json"):
            raise ValueError("demo belongs to a different release, use cleanup first")
        check_demo_runtime(self.manifest, self.env)
        check_tls(STATE, HOST)
        self.compose("config", "--quiet")
        status = self.compose("ps", "--status", "running", "--format", "{{.Service}}:{{.Health}}")
        health = dict(line.split(":", 1) for line in status.splitlines())
        if not {"repository", "edge"} <= health.keys() or any(
            health.get(service) != "healthy" for service in ("database", "api", "worker", "executor")
        ):
            self.compose("up", "-d", "--wait", "--wait-timeout", "180", "--pull", "missing")
        if not (STATE / "bootstrapped").exists():
            # The previous bootstrap may have committed before the launcher exited.
            if self.operator_exists("SELECT 1 FROM users WHERE slug = 'owner'"):
                from .demo_pipeline import Core

                Core(self)
            else:
                self.compose(
                    "run",
                    "--rm",
                    "--no-deps",
                    "-T",
                    "bootstrap",
                    "bootstrap",
                    "--user",
                    "owner",
                    "--name",
                    "Demo Owner",
                    "--email",
                    "owner@demo.test",
                    "--email-ownership-verified",
                    data=self.info["owner"] + "\n",
                )
            self.sql((ASSETS / "seed.sql").read_text())
            (STATE / "bootstrapped").touch()

    def operator_exists(self, query):
        result = self.compose(
            "exec",
            "-T",
            "database",
            "psql",
            "-XAtq",
            "-v",
            "ON_ERROR_STOP=1",
            "-U",
            "braidplane_operator",
            "-d",
            "braidplane",
            data=f"SELECT EXISTS ({query});",
        )
        if result not in ("t", "f"):
            raise ValueError("Cannot confirm demo database state")
        return result == "t"

    def clean(self):
        # A submitted job can outlive the launcher lock. Inspect only this
        # project's disposable database, even if the API certificate expired.
        if (STATE / "bootstrapped").exists():
            active = self.compose("ps", "--status", "running", "--services").splitlines()
            if "database" in active and self.operator_exists(
                "SELECT 1 FROM pipeline_runs WHERE status IN ('queued', 'running')"
            ):
                raise ValueError("Demo work may still be active. Wait for completion before cleanup.")
        self.compose("down", "--volumes", "--timeout", "45")
        for resource in ("container", "network", "volume"):
            if subprocess.check_output(
                [
                    "docker",
                    resource,
                    "ls",
                    "-aq" if resource == "container" else "-q",
                    "--filter",
                    f"label=com.docker.compose.project={self.project}",
                ],
                env=self.env,
            ).strip():
                raise ValueError(f"demo {resource} still present, retry cleanup")
        # Keep the deletion receipt outside the tree until the last file is gone.
        pending = STATE / "removed.json"
        pending.write_text(json.dumps(directory_identity(STATE)))
        receipt = STATE.with_suffix(".removed")
        pending.rename(receipt)
        finish_cleanup(receipt, STATE)


def directory_identity(directory):
    info = directory.lstat()
    return [str(directory), info.st_dev, info.st_ino]


def finish_cleanup(receipt, directory):
    if directory.is_symlink() or receipt.is_symlink():
        raise ValueError("unexpected link in cleanup state")
    identity = json.loads(receipt.read_text())
    if not isinstance(identity, list) or len(identity) != 3 or identity[0] != str(directory):
        raise ValueError("unrecognized demo cleanup receipt")
    if directory.exists():
        if identity != directory_identity(directory):
            raise ValueError("cleanup receipt belongs to a different directory")
        shutil.rmtree(directory)
    receipt.unlink()


def operate(action):
    staging = STATE.with_suffix(".initializing")
    if staging.exists() or staging.is_symlink():
        finish_cleanup(staging, STATE.with_suffix(".init"))
    receipt = STATE.with_suffix(".removed")
    if receipt.exists() or receipt.is_symlink():
        if action != "cleanup":
            raise ValueError("Interrupted teardown. Run cleanup before starting again.")
        finish_cleanup(receipt, STATE)
        return
    if not STATE.exists() and not STATE.is_symlink():
        if action == "cleanup":
            return
        initialize()
    demo = Demo()
    if action == "cleanup":
        demo.clean()
        return
    from . import demo_report
    from .demo_pipeline import execute

    try:
        demo_report.publish_progress(demo)
        demo.start()
        return execute(demo, action == "reset")
    except Exception:
        try:
            demo_report.publish_unavailable(demo)
        except Exception:
            pass
        raise


def bundle_directory(root):
    if (root / "release.json").is_file():
        return root
    location = root / ".worktree/settlement"
    bundles = [
        path
        for path in location.glob("braidplane-*")
        if path.resolve() == path
        and (path / "release.json").is_file()
        and (path / "scripts/installation/demo.py").is_file()
    ]
    if not bundles:
        raise ValueError(
            "No installed demo found. Extract a verified Core installer under .worktree/settlement/ "
            "or run this command from the extracted directory containing release.json."
        )
    if len(bundles) != 1:
        raise ValueError("Multiple demo bundles found. Run this command from the intended bundle directory.")
    return bundles[0]


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("action", nargs="?", choices=["run", "cleanup", "reset"], default="run")
    parser.add_argument("--headless", action="store_true")
    args = parser.parse_args()
    try:
        bundle = bundle_directory(ROOT)
    except ValueError as error:
        parser.exit(1, f"{error}\n")
    if bundle != ROOT:
        # Keep the installed code, manifest, lock and resource inventory together.
        result = subprocess.run(
            [sys.executable, "-E", "-s", "-m", "scripts.installation.demo", *sys.argv[1:]],
            cwd=bundle,
            check=False,
        )
        parser.exit(result.returncode)
    os.umask(0o077)
    try:
        lock = os.open(ROOT, os.O_RDONLY)
        try:
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
            url = operate(args.action)
        finally:
            os.close(lock)
    except BlockingIOError:
        parser.exit(1, "Another demo operation is active. Wait for it to finish.\n")
    except (KeyError, TypeError, IndexError):
        parser.exit(1, "Incomplete demo inventory or Core evidence. See INSTALL.md for recovery.\n")
    except (ValueError, OSError, subprocess.SubprocessError) as error:
        parser.exit(1, f"Settlement demo failed. {error}\nSee INSTALL.md for recovery.\n")
    if url:
        print(url, flush=True)
        if not args.headless:
            webbrowser.open(url)


if __name__ == "__main__":
    main()
