#!/usr/bin/env bash
# salvo on tokio-shim, with the tokio-util and tokio-rustls of adaptif-gatotkaca-tokio-shim (docs/QA.md, R107):
# that it is those, that it compiles with every feature, that no call goes round in a circle, and that it answers over TLS.
set -euo pipefail
cd "$(dirname "$0")/../web-tests/salvo"
target="$PWD/../../target/salvo"
cargo update -q tokio tokio-util tokio-rustls
../../scripts/only_the_shim.sh --all-features
# As for tokio, a patch that is not used is only a warning of cargo's. A package of the registry has a `source`.
theirs="$(cargo metadata -q --all-features --format-version 1 | jq -r '.packages[] | select((.name == "tokio-util" or .name == "tokio-rustls") and .source != null and (.source | startswith("registry"))) | .name')"
[[ -z "$theirs" ]] || {
    echo "FAIL  from crates.io, and not patched: $theirs"
    exit 1
}

# A crate may give a trait of its own a method that calls tokio's of the same name. If the shim lacks that one, the method calls itself: it compiles,
# and overflows the stack when it runs. The compiler warns of it, but cargo hides the warnings of dependencies, except with `-vv`.
circles() {
    local log="$target/circles.log"
    mkdir -p "$target"
    cargo check -vv --features full --target-dir "$target/circles" >"$log" 2>&1 || {
        grep -A7 -E '^error' "$log"
        exit 1
    }
    if grep -A6 'function cannot return without recursing' "$log"; then
        echo "FAIL  a call that calls itself: the shim lacks the method it means"
        exit 1
    fi
}

jobs=()
circles &
jobs+=($!)
for provider in ring aws; do
    cargo test -q --features "$provider" --target-dir "$target/$provider" &
    jobs+=($!)
done
for job in "${jobs[@]}"; do wait "$job"; done
