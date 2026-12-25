#!/usr/bin/env bash
# Fails unless the one `tokio` of the build in the current directory is tokio-shim. The arguments are cargo's, a `--config` with the patch.
#
# Without this guard tests could run on the real tokio, and pass (tokio-shim/AGENTS.md): an unused patch is only a warning of cargo's.
set -euo pipefail
# A package of the registry has a `source`, one of a path has none.
found="$(cargo metadata -q "$@" --format-version 1 | jq -r '.packages[] | select(.name == "tokio") | "\(.version) \(.source)"')"
[[ "$found" == *+snap.*" null" && "$found" != *$'\n'* ]] || {
    echo "FAIL  the build does not use the shim alone, but tokio: ${found:-none}"
    exit 1
}
