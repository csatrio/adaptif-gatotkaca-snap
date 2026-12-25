#!/usr/bin/env bash
# Runs the tests of gatotkaca-web on snap: its current commit is exported to target/web/source, and `tokio` replaced with `tokio-shim/`.
# That repository is only read.
#   scripts/test_web.sh [arguments of cargo test]
set -euo pipefail
cd "$(dirname "$0")/.."

web="${GATOTKACA_WEB:-$HOME/rust-dev/gatotkaca-web}"
root="$PWD"
dir="$root/target/web"
commit="$(git -C "$web" rev-parse HEAD)"

if [[ "$(cat "$dir/source.commit" 2>/dev/null || true)" != "$commit" ]]; then
    rm -rf "$dir/source"
    mkdir -p "$dir/source"
    git -C "$web" archive "$commit" | tar -x -C "$dir/source"
    echo "$commit" >"$dir/source.commit"
fi

cd "$dir/source"
patch=(--config "patch.crates-io.tokio.path=\"$root/tokio-shim\"")
export CARGO_TARGET_DIR="$dir/target"
# The lock file names the real tokio. Nothing else in it changes.
cargo update -q "${patch[@]}" tokio
"$root/scripts/only_the_shim.sh" "${patch[@]}"
echo "gatotkaca-web at ${commit:0:7}, on tokio-shim"
cargo test "${patch[@]}" "$@"
