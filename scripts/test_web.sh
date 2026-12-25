#!/usr/bin/env bash
# Runs the tests of gatotkaca-web on snap: its current commit is exported to target/web/source, and `tokio` replaced with `tokio-shim/`.
# That repository is only read.
#   scripts/test_web.sh normal|long [times]    all of them, compared by name with web-tests/gatotkaca-web.names (scripts/web_tests.py)
#   scripts/test_web.sh cargo <arguments of cargo test>
#   scripts/test_web.sh baseline normal|long   writes that list, on the real tokio
set -euo pipefail
cd "$(dirname "$0")/.."

web="${GATOTKACA_WEB:-$HOME/rust-dev/gatotkaca-web}"
root="$PWD"
dir="$root/target/web"
names="$root/web-tests/gatotkaca-web.names"
commit="$(git -C "$web" rev-parse HEAD)"

# Exports the commit to target/web/$1, if it is not there.
export_to() {
    if [[ "$(cat "$dir/$1.commit" 2>/dev/null || true)" != "$commit" ]]; then
        rm -rf "${dir:?}/$1"
        mkdir -p "$dir/$1"
        git -C "$web" archive "$commit" | tar -x -C "$dir/$1"
        echo "$commit" >"$dir/$1.commit"
    fi
    cd "$dir/$1"
}

mode="${1:-normal}"
if [[ "$mode" == baseline ]]; then
    # The one place for the real tokio (tokio-shim/AGENTS.md): a copy and a target directory of its own.
    export_to baseline-source
    export CARGO_TARGET_DIR="$dir/baseline"
    exec python3 -I "$root/scripts/web_tests.py" record "${2:-normal}" 1 "$commit" "$names" "$dir/logs/baseline" --locked
fi

export_to source
patch=(--config "patch.crates-io.tokio.path=\"$root/tokio-shim\"")
export CARGO_TARGET_DIR="$dir/target"
# The lock file names the real tokio. Nothing else in it changes.
cargo update -q "${patch[@]}" tokio
"$root/scripts/only_the_shim.sh" "${patch[@]}"
echo "gatotkaca-web at ${commit:0:7}, on tokio-shim"
case "$mode" in
    normal | long) exec python3 -I "$root/scripts/web_tests.py" compare "$mode" "${2:-1}" "$commit" "$names" "$dir/logs" "${patch[@]}" ;;
    cargo) exec cargo test "${patch[@]}" "${@:2}" ;;
    *) echo "usage: $0 normal|long [times] | cargo <arguments> | baseline normal|long" >&2 && exit 2 ;;
esac
