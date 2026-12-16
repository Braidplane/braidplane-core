"""Validate a portable or skills-only ZIP against the source and pinned schemas."""

import argparse
import hashlib
import json
from pathlib import Path
from zipfile import ZipFile

from jsonschema import Draft202012Validator

from build import SOURCE, server_config

DIGESTS = {
    "plugin.json": "0a4aad95ce337878ad38802ebf0daa3fde76abe3f65400c86bcbb1ec0b3ab883",
    "mcp.json": "6539175bfcdf43085855183e86da40ea94b166547a72b47ae9a0a390516d3acb",
}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    target = parser.add_mutually_exclusive_group(required=True)
    target.add_argument("--origin", help="Expected HTTPS origin of the bundled server")
    target.add_argument("--skills-only", action="store_true",
                        help="Check the ChatGPT web ZIP without bundled servers")
    parser.add_argument("schemas", type=Path)
    parser.add_argument("archive", type=Path)
    args = parser.parse_args()
    with ZipFile(args.archive) as archive:
        manifests = ["plugin.json"] if args.skills_only else list(DIGESTS)
        skills = {path.relative_to(SOURCE).as_posix(): path
                  for path in SOURCE.glob("skills/*/SKILL.md")}
        if sorted(archive.namelist()) != sorted([*manifests, *skills]):
            raise ValueError("Unexpected or missing files in plugin archive")
        for name, path in skills.items():
            if archive.read(name) != path.read_bytes():
                raise ValueError(f"Packaged skill differs from source: {name}")
        for name in manifests:
            raw = (args.schemas / name).read_bytes()
            if hashlib.sha256(raw).hexdigest() != DIGESTS[name]:
                raise ValueError(f"Unexpected schema digest for {name}")
            validator = Draft202012Validator(json.loads(raw))
            source = json.loads((SOURCE / name).read_bytes())
            packaged = json.loads(archive.read(name))
            validator.validate(source)
            validator.validate(packaged)
            if args.skills_only:
                source["name"] = "braidplane-skills"
            elif name == "mcp.json":
                source = server_config(args.origin)
            if packaged != source:
                raise ValueError(f"Unexpected plugin configuration: {name}")


if __name__ == "__main__":
    main()
