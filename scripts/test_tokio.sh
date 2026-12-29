#!/usr/bin/env bash
# Runs the own tests of tokio and tokio-util on tokio-shim, those that use nothing the shim leaves out (tokio-shim/scripts/tokio_tests.py).
#   scripts/test_tokio.sh [arguments of the test binary]
set -euo pipefail
cd "$(dirname "$0")/.."
dir="$PWD/target/tokio-tests"

# Their sources, unpacked by cargo. This crate is only fetched, never built: it is the one place that names the real tokio.
missing() { ! compgen -G "$HOME/.cargo/registry/src/*/$1" >/dev/null; }
if missing tokio-test-0.4.6 || missing tokio-util-0.7.20 || missing tokio-1.55.1; then
    fetch="$(mktemp -d)"
    mkdir "$fetch/src"
    touch "$fetch/src/lib.rs"
    printf '[package]\nname = "fetch"\nversion = "0.0.0"\n[dependencies]\ntokio = "=1.55.1"\ntokio-test = "=0.4.6"\ntokio-util = "=0.7.20"\n[workspace]\n' >"$fetch/Cargo.toml"
    (cd "$fetch" && cargo fetch -q)
    rm -r "$fetch"
fi

python3 -I tokio-shim/scripts/tokio_tests.py "$dir"
cd "$dir"
export CARGO_TARGET_DIR="$dir/target"
../../scripts/only_the_shim.sh
cargo test -q --test tokio_tests -- "$@"
