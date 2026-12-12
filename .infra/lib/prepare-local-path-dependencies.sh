#!/usr/bin/env bash
set -euo pipefail

project_root=$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd -P)

if [[ $# -eq 1 && "$1" == --check-locked ]]; then
    exec "$project_root/.infra/lib/check-locked-local-path-dependencies.sh"
fi

if (( $# > 0 )); then
    exec "$project_root/.infra/bin/prepare-local-path-dependencies.sh" "$@"
fi

source_root=${RS_INFRA_PROJECT_ROOT:-$project_root}
# The shared preparer reads exact pins in a layout without a Cargo manifest.
# Keep that layout beside the project so its sibling checkout paths resolve.
layout=$(mktemp -d "$(dirname "$source_root")/.magika-pinned-dependencies.XXXXXX")
cleanup() {
    rm -rf -- "$layout"
}
trap cleanup EXIT
mkdir -p "$layout/.infra/ci"
cp "$source_root/.infra/ci/pinned-source-dependencies.tsv" \
    "$layout/.infra/ci/local-path-dependencies.tsv"
RS_INFRA_PROJECT_ROOT="$layout" "$project_root/.infra/bin/prepare-local-path-dependencies.sh"
