#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."
python3.12 -m venv .worktree/docs-venv
python=.worktree/docs-venv/bin/python
"$python" -m pip install --require-hashes --only-binary=:all: -r requirements-docs.lock.txt
"$python" -m unittest scripts.test_check_docs
"$python" scripts/check_docs.py
if [[ ${1:-} == --pages ]]; then
    site=https://braidplane.github.io/braidplane-core/
    dest=out/pages/braidplane-core
    PUBLIC_DOCS_ENVIRONMENT=staging \
    PUBLIC_DOCS_SITE_URL="$site" \
    PUBLIC_DOCS_OPENAPI_URL="${site}api/openapi.yml" \
        "$python" -m mkdocs build --strict --config-file mkdocs.pages.yml --site-dir "$dest"
    cp api-schema/schema.yml "$dest/api/openapi.yml"
    "$python" scripts/check_pages.py "$dest"
    exit
fi
PUBLIC_DOCS_ENVIRONMENT=staging \
PUBLIC_DOCS_SITE_URL=https://docs.example.test/ \
PUBLIC_DOCS_OPENAPI_URL=https://api.example.test/openapi.json \
    "$python" -m mkdocs build --strict --config-file mkdocs.public.yml --site-dir out/docs
