#!/usr/bin/env bash
# Format one file of this repository with the formatter the gate uses. Called through `just format-file <file>`.
#   scripts/format_hook.sh <file.rs|file.sh>
set -euo pipefail
[[ $# -eq 1 ]] || {
    echo "usage: $0 <file>" >&2
    exit 2
}
root="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd -P)"
# `pwd -P` of the directory stands in for realpath, which macOS before 13 does not have.
f="$(cd "$(dirname "$1")" && pwd -P)/$(basename "$1")"
case "$f" in
    "$root"/*.rs) rustfmt --edition 2024 --config-path "$root/rustfmt.toml" "$f" ;;
    "$root"/*.sh) shfmt -w -i 4 -ci "$f" ;;
    *)
        echo "no formatter for: $1" >&2
        exit 1
        ;;
esac
