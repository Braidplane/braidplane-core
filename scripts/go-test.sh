#!/usr/bin/env bash
# The unit run and each of the five CI shards have separate profiles.
set -euo pipefail

if [[ ${CORE_GO_COVERAGE:-} != true ]]; then
    exec bash scripts/go-toolchain.sh test "$@"
fi

packages=$(bash scripts/go-test-packages.sh unit)
test -n "$packages"
coverpkg=$(paste -sd, - <<<"$packages")
profile=$(mktemp "$RUNNER_TEMP/go-coverage.XXXXXX")
trap 'rm -f "$profile"' EXIT
bash scripts/go-toolchain.sh test -covermode=set -coverpkg="$coverpkg" \
    -coverprofile="$profile" "$@"
python3 scripts/go_coverage.py "$RUNNER_TEMP/coverage.out" "$profile"
