#!/usr/bin/env python3
"""Run the local application while retaining its database and encryption keys."""
import argparse
import hashlib
import os
from pathlib import Path
import re
import signal
import ssl
import subprocess
import sys
import tempfile
import time
import urllib.request

ROOT = Path(__file__).resolve().parents[1]


def load_keys(path, database_exists):
    if path.is_symlink():
        raise ValueError("Local key file must not be a symbolic link")
    if not path.exists():
        if database_exists:
            raise ValueError("Database already exists but its key file is missing; restore the original keys")
        with open(path, "x", opener=lambda name, flags: os.open(name, flags, 0o600)) as output:
            for name in ("ENCRYPTION_KEY_HEX", "EXECUTION_REQUEST_KEY_HEX"):
                output.write(f"export {name}={os.urandom(32).hex()}\n")
    matches = re.fullmatch(r"export ENCRYPTION_KEY_HEX=([0-9a-f]{64})\nexport EXECUTION_REQUEST_KEY_HEX=([0-9a-f]{64})\n", path.read_text())
    if not matches:
        raise ValueError("Invalid local key file; restore it rather than generating replacement keys")
    if path.stat().st_mode & 0o077:
        raise ValueError("Local key file permissions must be 0600")
    return dict(zip(("ENCRYPTION_KEY_HEX", "EXECUTION_REQUEST_KEY_HEX"), matches.groups()))


def configure_https(env, directory, port):
    config = directory / "config.toml"
    config.write_text(Path(env["CONFIG_PATH"]).read_text() + """
[[mcp_oauth.clients]]
id = "community-codex"
name = "Community local Codex"
redirect_uris = ["http://localhost/callback", "http://127.0.0.1/callback"]
""")
    env.update(
        CONFIG_PATH=str(config), FRONTEND_URL="https://127.0.0.1:" + port,
        MCP_OAUTH_ENABLED="true", SESSION_COOKIE_SECURE="true", FRONTEND_SESSION_COOKIE_SECURE="true",
        SERVER_PROXY_HEADER="X-Forwarded-For", SERVER_TRUSTED_PROXIES="127.0.0.1",
        FRONTEND_SERVER_PROXY_HEADER="X-Forwarded-For", FRONTEND_SERVER_TRUSTED_PROXIES="127.0.0.1",
    )


def main(https=False):
    os.chdir(ROOT)
    state = ROOT / ".worktree/community"
    state.mkdir(parents=True, exist_ok=True)
    env = os.environ | {
        "COMPOSE_PROJECT_NAME": os.environ.get("COMPOSE_PROJECT_NAME", "braidplane-community"),
        "DB_HOST": "127.0.0.1", "DB_PORT": os.environ.get("DB_PORT", "35432"),
        "DB_USER": "postgres", "DB_PASSWORD": "postgres", "DB_DATABASE": "braidplane", "DB_SSL_MODE": "disable",
        "DEPLOYMENT_PROFILE": "local", "CONFIG_PATH": str(ROOT / "config.toml"),
        "SELF_SERVICE_REGISTRATION_ENABLED": os.environ.get("SELF_SERVICE_REGISTRATION_ENABLED", "true"),
        "SERVER_HOST": "127.0.0.1", "SERVER_PORT": os.environ.get("SERVER_PORT", "3001"),
        "FRONTEND_SERVER_HOST": "127.0.0.1", "FRONTEND_SERVER_PORT": os.environ.get("FRONTEND_SERVER_PORT", "3002"),
        "MAILPIT_SMTP_PORT": os.environ.get("MAILPIT_SMTP_PORT", "31025"),
        "MAILPIT_WEB_PORT": os.environ.get("MAILPIT_WEB_PORT", "38025"),
    }
    env["FRONTEND_URL"] = "http://127.0.0.1:" + env["FRONTEND_SERVER_PORT"]
    env["BACKEND_API_URL"] = "http://127.0.0.1:" + env["SERVER_PORT"]
    env["SMTP_HOST"] = "127.0.0.1:" + env["MAILPIT_SMTP_PORT"]
    worker_port = os.environ.get("COMMUNITY_WORKER_PORT", "3003")
    ports = [env[name] for name in ("DB_PORT", "SERVER_PORT", "FRONTEND_SERVER_PORT", "MAILPIT_SMTP_PORT", "MAILPIT_WEB_PORT")] + [worker_port]
    if https:
        if "COMPOSE_PROJECT_NAME" not in os.environ:
            suffix = hashlib.sha256(os.fsencode(ROOT)).hexdigest()[:12]
            env["COMPOSE_PROJECT_NAME"] = "community-https-" + suffix
        https_port = env.get("COMMUNITY_HTTPS_PORT", "3443")
        ports.append(https_port)
    if len(set(ports)) != len(ports) or any(
        not port.isdecimal() or not 0 < int(port) < 65536 or (https and port != str(int(port)))
        for port in ports
    ):
        raise ValueError("Local services require distinct valid ports")
    existing = subprocess.check_output(["docker", "compose", "ps", "--all", "--quiet", "database"], env=env, text=True).strip()
    env.update(load_keys(state / "keys.env", bool(existing)))
    cert = ROOT / "docker/mailpit/mail.example.com-cert.pem"
    key = ROOT / "docker/mailpit/mail.example.com-key.pem"
    if not cert.exists() or not key.exists():
        subprocess.run(["bash", "scripts/generate-email-cert.sh"], check=True, env=env)
    subprocess.run(["task", "build"], check=True, env=env)
    if https:
        subprocess.run(["bash", "scripts/go-toolchain.sh", "build", "-o", "out/devhttps", "./scripts/devhttps"], check=True, env=env)
    subprocess.run(["docker", "compose", "up", "-d", "--wait", "database", "email-mailpit"], check=True, env=env)
    subprocess.run(["task", "migrate-run"], check=True, env=env)
    if https:
        with tempfile.TemporaryDirectory(dir=state, prefix="https-") as directory:
            configure_https(env, Path(directory), https_port)
            serve(env, state, worker_port, https_port, Path(directory) / "ca.pem")
    else:
        serve(env, state, worker_port)


def serve(env, state, worker_port, https_port=None, ca=None):
    processes, logs = [], []
    def interrupt(_signum, _frame):
        raise KeyboardInterrupt
    signal.signal(signal.SIGTERM, interrupt)
    try:
        services = [
            ("api", ["out/braidplane-server", "api"], {}),
            ("worker", ["out/braidplane-server", "worker"], {"SERVER_PORT": worker_port}),
            ("frontend", ["out/frontend"], {}),
        ]
        if ca:
            services.append(("https", [str(ROOT / "out/devhttps"), https_port, env["FRONTEND_SERVER_PORT"]], {}))
        for role, command, overrides in services:
            output = (state / (role + ".log")).open("a")
            logs.append(output)
            if role == "https":
                process = subprocess.Popen(command, cwd=ca.parent, env={}, stdout=output, stderr=subprocess.STDOUT)
            else:
                process = subprocess.Popen(command, env=env | overrides, stdout=output, stderr=subprocess.STDOUT)
            processes.append(process)
        pending = {env["BACKEND_API_URL"] + "/readyz", "http://127.0.0.1:" + worker_port + "/readyz", env["FRONTEND_URL"] + "/auth/login"}
        if ca:
            pending.add(env["FRONTEND_URL"] + "/.well-known/oauth-protected-resource/api/mcp")
        deadline = time.monotonic() + 60
        while True:
            if any(process.poll() is not None for process in processes):
                raise RuntimeError("A local service exited; see .worktree/community/*.log")
            for url in list(pending):
                try:
                    context = None
                    if url.startswith("https:"):
                        context = ssl.create_default_context(cafile=str(ca))
                    with urllib.request.urlopen(url, timeout=1, context=context) as response:
                        if response.status == 200 and (not ca or response.url == url):
                            pending.remove(url)
                except OSError:
                    pass
            if pending and time.monotonic() >= deadline:
                raise RuntimeError("Local services did not become ready; see .worktree/community/*.log")
            if not pending and deadline:
                if ca:
                    print(f"Compose project: {env['COMPOSE_PROJECT_NAME']}\nLocal HTTPS CA: {ca}")
                print(f"Application: {env['FRONTEND_URL']}\nMail: http://127.0.0.1:{env['MAILPIT_WEB_PORT']}\nCtrl-C stops application processes; database, mail and keys are retained.", flush=True)
                deadline = 0
            time.sleep(1)
    finally:
        for process in processes:
            if process.poll() is None:
                process.terminate()
        for process in processes:
            try:
                process.wait(timeout=40)
            except subprocess.TimeoutExpired:
                process.kill()
                process.wait()
        for output in logs:
            output.close()


if __name__ == "__main__":
    try:
        parser = argparse.ArgumentParser()
        parser.add_argument("--https", action="store_true")
        main(parser.parse_args().https)
    except KeyboardInterrupt:
        pass
    except (ValueError, RuntimeError, OSError, subprocess.CalledProcessError) as error:
        sys.exit(str(error))
