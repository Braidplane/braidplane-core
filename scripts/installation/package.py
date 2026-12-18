"""Build a deterministic, source-independent installation tools archive."""
import argparse
import gzip
import hashlib
import json
import os
from pathlib import Path
import tarfile
import tempfile

from cli.scripts.release import add_tar_file
from .release import IMAGE, read_manifest

ROOT = Path(__file__).resolve().parents[2]
TOOLS = ("demo.py", "demo_pipeline.py", "demo_report.py", "release.py", "prepare.py", "preflight.py", "lifecycle.py", "upgrade.py", "backup.py", "restore_probe.py", "restore.py", "compose.json", "Caddyfile", "execution-grants.sql")


def package(manifest_path, output, release_metadata=None, *, checkout=ROOT, postgres_predecessors=None):
    source = checkout / "scripts/installation"
    manifest = read_manifest(manifest_path)
    # PostgreSQL REL_18_7, f5c41f6681c910b3f69951bf6fb97c6d74605d25/COPYRIGHT
    notice = (source / "postgresql.COPYRIGHT").read_bytes()
    if hashlib.sha256(notice).hexdigest() != "3d6af92ff8a4c2cdf69afb1cf44edea727922f5cd0cf8b5f72b11cdecac8fdfd":
        raise ValueError("expected PostgreSQL 18.7 server COPYRIGHT")
    prefix = f"braidplane-{manifest['version']}-{manifest['platform'].replace('/', '-')}"
    files = {f"scripts/installation/{name}": (source / name).read_bytes() for name in TOOLS}
    files.update({
        "scripts/__init__.py": b"", "scripts/installation/__init__.py": b"",
        "scripts/self-hosted-runtime-grants.sql": (source.parent / "self-hosted-runtime-grants.sql").read_bytes(),
        "release.json": (json.dumps(manifest, indent=2, sort_keys=True) + "\n").encode(),
        "INSTALL.md": (source / "INSTALL.md").read_bytes(),
        "RECOVERY.md": (source / "RECOVERY.md").read_bytes(),
        "scripts/installation/postgresql.COPYRIGHT": notice,
        "LICENSE": (checkout / "LICENSE").read_bytes(), "NOTICE": (checkout / "NOTICE").read_bytes(),
    })
    if postgres_predecessors is not None:
        if any(not isinstance(image, str) or not IMAGE.fullmatch(image) for image in postgres_predecessors):
            raise ValueError("invalid PostgreSQL security update predecessor")
        files["postgres-previous-images"] = "".join(image + "\n" for image in postgres_predecessors).encode()
        files["installer-images.Dockerfile"] = (checkout / "docker/installer-images.Dockerfile").read_bytes()
    if release_metadata is not None:
        if set(release_metadata) != {"release-plan.json", "release-inputs.json", "CHANGELOG.md"}:
            raise ValueError("incomplete candidate release metadata")
        files.update(release_metadata)
    for name in ("first-result.pipeline.json", "input.json", "expected.json", "write-operation.json"):
        files[f"first-result/{name}"] = (source / "first-result" / name).read_bytes()
    for name in ("index.html", "page.js", "page.css", "seed.sql", "git.pl", "Caddyfile", "settlement.pipeline.yaml", "compare-lines.sql",
                 "write-comparisons.sql", "write-totals.sql"):
        files[f"scripts/installation/settlement/{name}"] = (source / "settlement" / name).read_bytes()
    for extension in ("js", "css"):
        name = f"settlement-review.{extension}"
        files[f"scripts/installation/settlement/{name}"] = (checkout / "frontend/assets" / extension / name).read_bytes()
    files["SHA256SUMS"] = "".join(f"{hashlib.sha256(data).hexdigest()}  {name}\n" for name, data in sorted(files.items())).encode()
    output = Path(output)
    # Build beside the destination, then publish without replacing an existing artifact.
    with tempfile.TemporaryDirectory(prefix=".braidplane-package-", dir=output.parent) as temporary:
        archive_path = Path(temporary) / "bundle.tar.gz"
        with archive_path.open("wb") as raw:
            with gzip.GzipFile(filename="", mode="wb", fileobj=raw, mtime=0) as compressed:
                with tarfile.open(fileobj=compressed, mode="w", format=tarfile.GNU_FORMAT) as archive:
                    for name, data in sorted(files.items()):
                        add_tar_file(archive, prefix + "/" + name, data, 0o644)
        os.link(archive_path, output)
    return hashlib.sha256(output.read_bytes()).hexdigest()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("manifest", type=Path)
    parser.add_argument("output", type=Path)
    args = parser.parse_args()
    try:
        digest = package(args.manifest, args.output)
    except (ValueError, OSError) as error:
        parser.exit(1, f"bundle packaging failed: {error}\n")
    print(f"{digest}  {args.output.name}")


if __name__ == "__main__":
    main()
