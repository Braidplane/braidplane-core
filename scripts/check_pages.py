"""Check rendered links against the GitHub project mount, without network access."""

import json
from pathlib import Path
import sys
from urllib.parse import unquote, urljoin, urlsplit

from check_docs import Links

SITE = "https://braidplane.github.io/braidplane-core/"
INSTALL = "https://github.com/Braidplane/braidplane-core/blob/main/scripts/installation/INSTALL.md"
DEMO = "getting-started/settlement-review/"


class Page(Links):
    def __init__(self, html):
        self.canonicals = []
        self.noindex = False
        self.videos = []
        super().__init__(html)

    def handle_starttag(self, tag, attrs):
        super().handle_starttag(tag, attrs)
        attrs = dict(attrs)
        if tag == "link" and attrs.get("rel") == "canonical":
            self.canonicals.append(attrs.get("href"))
        if tag == "meta" and attrs.get("name") == "robots":
            self.noindex = "noindex" in attrs.get("content", "").split(",")
        if tag == "video":
            self.videos.append(attrs["src"])
            self.targets.append(attrs["poster"])


def check(root):
    mount = urlsplit(SITE)
    pages = {}
    for file in root.rglob("*.html"):
        path = file.relative_to(root).as_posix().removesuffix("index.html")
        page = pages[path] = Page(file.read_text())
        if path != "404.html" and (page.canonicals != [SITE + path] or not page.noindex):
            raise ValueError(f"{path}: expected noindex and canonical {SITE + path}")
        for target in page.targets:
            url = urlsplit(urljoin(SITE + path, target))
            if url.hostname != mount.hostname:
                continue
            if url.scheme != mount.scheme or url.netloc != mount.netloc or not url.path.startswith(mount.path):
                raise ValueError(f"{path}: off-project link {target}")
            local = unquote(url.path.removeprefix(mount.path))
            dest = (root / local).resolve()
            if dest.is_dir():
                dest /= "index.html"
            if not dest.is_relative_to(root) or not dest.is_file() or not dest.stat().st_size:
                raise ValueError(f"{path}: missing target {target}")

    for target in (INSTALL, "upgrade-v0.6/", DEMO, "api/"):
        if target not in pages[""].targets:
            raise ValueError(f"missing home link to {target}")
    if SITE + "api/openapi.yml" not in pages["api/"].targets:
        raise ValueError("API reference must link to the project schema")
    if "technical.mp4" not in pages[DEMO].videos:
        raise ValueError("missing Settlement Review walkthrough")
    search = json.loads((root / "search/search_index.json").read_text())
    if not any(d["location"] == DEMO and "Settlement Review" in d["title"] for d in search["docs"]):
        raise ValueError("Settlement Review missing from search")
    print(f"Checked {len(pages)} HTML files at {SITE}")


if __name__ == "__main__":
    check(Path(sys.argv[1]).resolve())
