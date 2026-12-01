#!/usr/bin/env python3
"""Create an installation manifest from Core image build metadata."""
import argparse
import json
import re
from pathlib import Path

from scripts.installation.release import IMAGE, IMAGES, validate


def release_config(config):
    if (not isinstance(config, dict) or set(config) != {"platform", "platforms", "edge", "postgres", "postgres_predecessors"} or
            config["platforms"] != ["linux/amd64", "linux/arm64"] or config["platform"] not in config["platforms"] or
            any(not isinstance(config[name], str) or not IMAGE.fullmatch(config[name]) for name in ("edge", "postgres"))):
        raise ValueError("invalid reviewed release configuration")
    predecessors = config["postgres_predecessors"]
    if not isinstance(predecessors, dict) or set(predecessors) != set(config["platforms"]):
        raise ValueError("invalid PostgreSQL predecessor platforms")
    for images in predecessors.values():
        if (not isinstance(images, list) or
                any(not isinstance(image, str) or not IMAGE.fullmatch(image) for image in images) or
                len(set(images)) != len(images)):
            raise ValueError("invalid reviewed PostgreSQL predecessors")
    return config


def candidate(repository, revision, version, platform, metadata):
    if not re.fullmatch(r"[a-z0-9]+(?:[._-][a-z0-9]+)*/[a-z0-9]+(?:[._-][a-z0-9]+)*", repository):
        raise ValueError("invalid Core repository")
    if not isinstance(metadata, dict) or set(metadata) != set(IMAGES):
        raise ValueError("build metadata must contain all Core release images")
    images = {}
    for component in IMAGES:
        digest = metadata[component].get("containerimage.digest") if isinstance(metadata[component], dict) else None
        if not isinstance(digest, str) or not re.fullmatch(r"sha256:[0-9a-f]{64}", digest):
            raise ValueError(f"missing image digest for {component}")
        images[component] = f"ghcr.io/{repository}-{component}@{digest}"
    return validate({"version": version, "core_revision": revision, "platform": platform, "images": images})


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("repository", help="lowercase GitHub owner/repository")
    parser.add_argument("revision")
    parser.add_argument("version")
    parser.add_argument("platform")
    parser.add_argument("metadata", type=Path, help="directory with a Buildx JSON file per Core image")
    parser.add_argument("output", type=Path)
    args = parser.parse_args()
    try:
        metadata = {name: json.loads((args.metadata / f"{name}.json").read_text()) for name in IMAGES}
        release = candidate(args.repository, args.revision, args.version, args.platform, metadata)
        with args.output.open("x") as output:
            json.dump(release, output, indent=2, sort_keys=True)
            output.write("\n")
    except (OSError, ValueError, TypeError) as error:
        parser.exit(1, f"candidate preparation failed: {error}\n")


if __name__ == "__main__":
    main()
