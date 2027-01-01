#!/usr/bin/env bash
# Runs the tests of gatotkaca-web on snap: its current commit is exported to target/web/source, and `tokio` replaced with `tokio-shim/`.
# That repository is only read.
#   scripts/test_web.sh normal|long [times]    all of them, compared by name with web-tests/gatotkaca-web.<system>.names (scripts/web_tests.py)
#   scripts/test_web.sh direct normal|long [times]   those of its crate `tests`, their servers on snap's own interface (web-tests/engine)
#   scripts/test_web.sh cargo <arguments of cargo test>
#   scripts/test_web.sh baseline normal|long   writes that list, on the real tokio
set -euo pipefail
cd "$(dirname "$0")/.."

web="${GATOTKACA_WEB:-$HOME/rust-dev/gatotkaca-web}"
root="$PWD"
dir="$root/target/web"
# one list for each system, since tests exist on one only (docs/QA.md, R35)
names="$root/web-tests/gatotkaca-web.$(uname -s | tr '[:upper:]' '[:lower:]').names"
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

# How web_tests.py compares, and what is left of the arguments.
action=compare
if [[ "$mode" == direct ]]; then
    action=direct
    mode="${2:-normal}"
    shift
    export_to direct-source
    # The engine of the tests is the one thing that changes. With their own times, so that only a change is compiled again.
    rm -f crates/tests/src/tokio_engine/{mod,net,timer,fs}.rs
    cp -p "$root"/web-tests/engine/*.rs crates/tests/src/tokio_engine/
    # Its engines have to implement the traits that its crates ask for: those of snap's version of the interface (docs/QA.md, R100).
    interface="$(sed -n 's/^adaptif-gatotkaca-runtime = "\(.*\)"$/\1/p' "$root/Cargo.toml")"
    sed -i "s/^\(adaptif-gatotkaca-runtime = { version = \)\"[^\"]*\"/\1\"$interface\"/" Cargo.toml
    grep -q "^adaptif-gatotkaca-runtime = { version = \"$interface\"" Cargo.toml || {
        echo "FAIL  no version of the interface to replace" >&2
        exit 1
    }
    if ! grep -q adaptif-gatotkaca-snap crates/tests/Cargo.toml; then
        printf '\n[dev-dependencies.adaptif-gatotkaca-snap]\npath = "%s"\n' "$root" >>crates/tests/Cargo.toml
    fi
else
    export_to source
fi
# The shim names snap by its version, which is that beside it here and not the one on crates.io (docs/QA.md, R105).
patch=(
    --config "patch.crates-io.tokio.path=\"$root/tokio-shim\""
    --config "patch.crates-io.adaptif-gatotkaca-snap.path=\"$root\""
    --config "patch.crates-io.gatotkaca-snap-core.path=\"$root/gatotkaca-snap-core\""
)
export CARGO_TARGET_DIR="$dir/target"
# The lock file names the real tokio. Nothing else in it changes.
cargo update -q "${patch[@]}" tokio
"$root/scripts/only_the_shim.sh" "${patch[@]}"
if [[ "$action" == direct ]]; then
    echo "gatotkaca-web at ${commit:0:7}, on snap's interface"
else
    echo "gatotkaca-web at ${commit:0:7}, on tokio-shim"
fi
case "$mode" in
    normal | long) exec python3 -I "$root/scripts/web_tests.py" "$action" "$mode" "${2:-1}" "$commit" "$names" "$dir/logs/$action" "${patch[@]}" ;;
    cargo) exec cargo test "${patch[@]}" "${@:2}" ;;
    *) echo "usage: $0 [direct] normal|long [times] | cargo <arguments> | baseline normal|long" >&2 && exit 2 ;;
esac
