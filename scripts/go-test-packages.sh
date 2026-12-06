#!/usr/bin/env bash
# Prints Go package import paths for the requested local test boundary.

set -euo pipefail

mode="${1:-}"

case "$mode" in
  unit)
    bash scripts/go-toolchain.sh list ./... | awk '$0 !~ /\/e2e($|\/)/ { print }'
    ;;
  e2e)
    index="${GO_E2E_SHARD_INDEX:-0}"
    count="${GO_E2E_SHARD_COUNT:-1}"
    if ! [[ "$index" =~ ^(0|[1-9][0-9]*)$ && "$count" =~ ^[1-9][0-9]*$ ]] || (( index >= count )); then
      echo "Go E2E shard index must be zero-based and less than a positive shard count" >&2
      exit 2
    fi
    # Browser support executables are not Go test suites. Sort before partitioning.
    bash scripts/go-toolchain.sh list -f '{{if or .TestGoFiles .XTestGoFiles}}{{.ImportPath}}{{end}}' ./... |
      awk '$0 ~ /\/e2e($|\/)/ { print }' | LC_ALL=C sort |
      awk -v shard="$index" -v count="$count" '
        {
          reserved = (count == 5)
          if (reserved && $0 == "github.com/Braidplane/braidplane-core/service/mcpauthsvc/e2e") {
            if (shard == 4) print
            next
          }
          partitions = reserved ? count - 1 : count
          target = (ordinary++ % partitions)
          # Keep the native crash rehearsal off the shard with backend and query integration.
          if ((count == 4 || reserved) && $0 == "github.com/Braidplane/braidplane-core/service/pipelinesvc/e2e") {
            target = 3
          }
          if (target == shard) print
        }'
    ;;
  *)
    echo "usage: scripts/go-test-packages.sh unit|e2e" >&2
    exit 2
    ;;
esac
