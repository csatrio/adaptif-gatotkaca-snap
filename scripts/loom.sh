#!/usr/bin/env bash
# Runs the loom models of `loom-models/`: every order of the operations that race in the task and the reactor of `gatotkaca-snap-core`
# and in the executor of the library.
#   scripts/loom.sh [small|full] [a filter of cargo test]
# small: the models of two threads, within three minutes. full: those of three parties as well (the modules `full`), within thirty.
# The limit fails the run: a model over it is split, not given more time.
set -euo pipefail
cd "$(dirname "$0")/../loom-models"

tier="${1:-small}"
shift || true
case "$tier" in
    small) limit=180 skip=(--skip ::full::) ;;
    full) limit=1800 skip=() ;;
    *)
        echo "usage: $0 [small|full] [filter]" >&2
        exit 2
        ;;
esac

# These end a run early, which then passes.
for name in $(env | grep -o '^LOOM_[A-Z_]*' || true); do
    unset "$name"
done

target=../target/loom
cargo fmt -p snap-loom-task -p snap-loom-io -p snap-loom-core -p snap-loom-executor -- --check -l
cargo clippy -q --workspace --all-targets --target-dir "$target" --message-format=short -- -D warnings
# Before the clock starts.
cargo test -q --workspace --target-dir "$target" --no-run

log="$target/models.log"
if ! timeout "$limit" cargo test -q --workspace --target-dir "$target" -- "$@" "${skip[@]}" >"$log" 2>&1; then
    # A deadlock ends the process without a result: the first panic says which model it was.
    grep -a -A1 -m4 -E "^thread .* panicked at|^deadlock|^Causality violation" "$log" || tail -n 20 "$log"
    echo "FAIL  the models failed, or took more than $limit seconds: $log" >&2
    exit 1
fi
passed="$(grep -a -oE '[0-9]+ passed' "$log" | awk '{ sum += $1 } END { print sum + 0 }')"
# A filter that matches nothing passes too.
((passed > 0)) || {
    echo "FAIL  no model ran" >&2
    exit 1
}
echo "$passed models passed"
