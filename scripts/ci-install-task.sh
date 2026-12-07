#!/usr/bin/env bash
# Install the pinned Task binary for a Community CI job.
set -euo pipefail

task_bin_dir=${1:?pass the CI binary directory}
if [[ -x "$task_bin_dir/task" ]]; then
    exit 0
fi

script_dir="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
# shellcheck source=ci/toolchain/versions.env
source "$script_dir/../ci/toolchain/versions.env"

mkdir -p "$task_bin_dir"
install_log=$(mktemp)
trap 'rm -f "$install_log"' EXIT

for attempt in 1 2 3; do
    if GOBIN="$task_bin_dir" bash "$script_dir/go-toolchain.sh" install "github.com/go-task/task/v3/cmd/task@v$TASK_VERSION" 2>&1 | tee "$install_log"; then
        exit 0
    else
        status=$?
    fi
    if (( attempt == 3 )) || ! grep -Eq 'https://sum\.golang\.org/.*: stream error:' "$install_log"; then
        exit "$status"
    fi
    printf 'Go checksum service stream interrupted Task installation. Retrying in %s seconds.\n' "$((attempt * 5))" >&2
    sleep "$((attempt * 5))"
done
