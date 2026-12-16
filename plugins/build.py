"""Build the workflow skills alone or with deployment-specific MCP plugins."""

import argparse
import json
import re
from pathlib import Path
from urllib.parse import urlsplit
from zipfile import ZipFile, ZipInfo

SOURCE = Path(__file__).parent / "braidplane"


def endpoint(origin):
    if not re.fullmatch(r"https://[A-Za-z0-9.-]+(:[0-9]+)?", origin):
        raise ValueError("Expected HTTPS origin only, without credentials or path")
    url = urlsplit(origin)
    if url.port == 0 or any(not re.fullmatch(r"[a-z0-9]([a-z0-9-]{0,61}[a-z0-9])?", label)
                            for label in url.hostname.split(".")):
        raise ValueError("Invalid host or port")
    return origin + "/api/mcp"


def encode(value):
    return (json.dumps(value, indent=2) + "\n").encode()


def write_archive(path, files):
    with ZipFile(path, "w") as archive:
        for name, data in files.items():
            archive.writestr(ZipInfo(name), data)


def server_config(origin):
    mcp = json.loads((SOURCE / "mcp.json").read_bytes())
    if mcp != {"$schema": "https://agent-plugins.org/schemas/1.0.0/mcp.schema.json",
               "mcpServers": {"braidplane": {"type": "streamable-http",
                                            "url": "https://deployment.invalid/api/mcp"}}}:
        raise ValueError("Unexpected server configuration")
    mcp["mcpServers"]["braidplane"]["url"] = endpoint(origin)
    return mcp


def build(origin, output):
    manifest = json.loads((SOURCE / "plugin.json").read_bytes())
    version = manifest["version"]
    if not re.fullmatch(r"[0-9]+\.[0-9]+\.[0-9]+", version):
        raise ValueError("Expected numeric plugin version")
    skills = {path.relative_to(SOURCE).as_posix(): path.read_bytes()
              for path in sorted(SOURCE.glob("skills/*/SKILL.md"))}
    # ChatGPT marked the loopback bundle desktop-only. Keep the web package
    # independent of the selected deployment and give it a distinct name.
    web = {"plugin.json": encode(dict(manifest, name="braidplane-skills")), **skills}
    mcp = server_config(origin) if origin is not None else None
    # Never leave old skills or client configuration in a rebuilt marketplace.
    output.mkdir(parents=True, exist_ok=False)
    write_archive(output / f"braidplane-{version}-skills.zip", web)
    if mcp is None:
        return

    url = mcp["mcpServers"]["braidplane"]["url"]
    portable = {"plugin.json": encode(manifest), "mcp.json": encode(mcp)}
    claude = {
        ".claude-plugin/plugin.json": encode({k: manifest[k] for k in ("name", "version", "description", "author")}),
        ".mcp.json": encode({"mcpServers": {"braidplane": {"type": "http", "url": url}}}),
    }
    entry = {"name": "braidplane", "source": "./braidplane"}
    markets = {
        "portable": (".agents/plugins", {"name": "bp-local", "plugins": [
            dict(entry, category="Productivity", policy={
                "installation": "AVAILABLE", "authentication": "ON_INSTALL"})]}),
        "claude": (".claude-plugin", {"name": "bp-local", "owner": manifest["author"],
                                      "plugins": [entry]}),
    }
    for target, files in (("portable", portable), ("claude", claude)):
        directory, market = markets[target]
        root = output / target
        (root / directory).mkdir(parents=True)
        (root / directory / "marketplace.json").write_bytes(encode(market))
        package = {**files, **skills}
        for name, data in package.items():
            path = root / "braidplane" / name
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_bytes(data)
        write_archive(output / f"braidplane-{version}-{target}.zip", package)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--skills-only", action="store_true",
                        help="Build just the ChatGPT web ZIP without a server")
    parser.add_argument("origin", nargs="?", help="HTTPS origin for bundled MCP")
    parser.add_argument("output", type=Path)
    args = parser.parse_args()
    if args.skills_only != (args.origin is None):
        parser.error("provide either an HTTPS origin or --skills-only")
    build(args.origin, args.output)
