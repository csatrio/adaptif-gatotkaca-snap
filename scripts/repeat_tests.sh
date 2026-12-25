#!/usr/bin/env bash
# Runs the test binaries again and again, all at the same time, so that what goes wrong once in a thousand shows.
#   scripts/repeat_tests.sh [seconds]
set -euo pipefail
cd "$(dirname "$0")/.."

seconds="${1:-45}"
dir=target/repeat
rm -rf "$dir"
mkdir -p "$dir"
cargo test -q --workspace --all-features --no-run
cargo test --workspace --all-features --no-run --message-format=json 2>/dev/null |
    jq -r 'select(.executable != null and .profile.test) | "\(.target.name) \(.executable)"' | sort -u >"$dir/binaries"

repeat() {
    local name="$1" binary="$2" runs=0 failed=0
    while ((SECONDS < seconds)); do
        runs=$((runs + 1))
        if ! timeout 60 "$binary" -q >"$dir/$name.log" 2>&1; then
            failed=$((failed + 1))
            cp "$dir/$name.log" "$dir/$name.failed.$runs"
        fi
    done
    echo "$name: $failed of $runs runs failed"
}

SECONDS=0
while read -r name binary; do
    repeat "$name" "$binary" &
done <"$dir/binaries"
wait

if compgen -G "$dir/*.failed.*" >/dev/null; then
    grep -a -A4 "panicked at" "$dir"/*.failed.* | head -n 40
    exit 1
fi
