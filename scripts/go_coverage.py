"""Union Go set profiles, retaining uncovered blocks and excluding generated files."""
import argparse
from functools import cache
from pathlib import Path
import re

MODULE = "github.com/Braidplane/braidplane-core/"


@cache
def generated(path):
    # Only comments before the first Go token can mark a file as generated.
    source = path.read_bytes().removeprefix(b"\xef\xbb\xbf")
    header = re.compile(rb"\s+|//[^\n]*|/\*.*?\*/", re.DOTALL)
    offset = 0
    while match := header.match(source, offset):
        if (offset == 0 or source.startswith(b"\n", offset - 1)) and re.fullmatch(
            rb"// Code generated .* DO NOT EDIT\.\r?", match[0]
        ):
            return True
        offset = match.end()
    return False


def merge(profiles, output, root=Path(".")):
    blocks = {}
    for profile in profiles:
        with profile.open("rb") as stream:
            if stream.readline() != b"mode: set\n":
                raise ValueError(f"{profile}: expected Go set profile")
            found = False
            for line in stream:
                key, hit = line.rstrip().rsplit(b" ", 1)
                if hit not in (b"0", b"1"):
                    raise ValueError(f"{profile}: invalid coverage count")
                blocks[key] = hit == b"1" or blocks.get(key, False)
                found = True
            if not found:
                raise ValueError(f"{profile}: empty coverage profile")

    with output.open("wb") as stream:
        stream.write(b"mode: set\n")
        for key, covered in sorted(blocks.items()):
            match = re.fullmatch(rb"(.+\.go):\d+\.\d+,\d+\.\d+ \d+", key)
            if not match:
                raise ValueError(f"invalid Go coverage block: {key!r}")
            filename = match[1].decode()
            path = Path(filename.removeprefix(MODULE))
            if not filename.startswith(MODULE) or path.is_absolute() or ".." in path.parts:
                raise ValueError(f"unexpected Go source path: {filename}")
            if not generated(root / path):
                stream.write(key + (b" 1\n" if covered else b" 0\n"))
        if stream.tell() == len(b"mode: set\n"):
            raise ValueError("no non-generated coverage blocks")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("output", type=Path)
    parser.add_argument("profiles", type=Path, nargs="+")
    args = parser.parse_args()
    merge(args.profiles, args.output)
