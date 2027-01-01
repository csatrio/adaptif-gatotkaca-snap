set shell := ["bash", "-euo", "pipefail", "-c"]

# sccache is used when installed, and only from here: written into a manifest or .cargo/config.toml it would leak
# into other builds. mold: unix except Apple.
export RUSTC_WRAPPER := `command -v sccache || true`
export RUSTFLAGS := if os() == "macos" { "" } else if os_family() == "unix" { `command -v mold >/dev/null && echo "-C link-arg=-fuse-ld=mold" || true` } else { "" }

# Every shell script in the repository, tracked or new.
shell_files := "git ls-files -z --cached --others --exclude-standard -- '*.sh'"

# List the recipes.
default:
    @just --list

# Format everything.
fmt: fmt-rust fmt-shell

# Format check, lint and dependency rule. Writes no source.
check: check-rust check-contracts check-errors check-tests check-systems check-shim check-shell
    @if [ -e .github/workflows ]; then echo 'AGENTS.md rule 14: no CI workflow in this repository' >&2; exit 1; fi

# Tests.
test: test-rust

# The done gate: run before declaring work finished.
verify: check test

own_packages := "-p adaptif-gatotkaca-snap -p gatotkaca-snap-contracts -p gatotkaca-snap-core -p tokio"

# Everything but the shim, which nothing of snap needs.
build:
    cargo build -q

# By name, since `--all` also formats what a path leads to: the repository of the shim, when it is tested from its folder.
fmt-rust:
    cargo fmt {{ own_packages }}
    cargo fmt --manifest-path loom-models/Cargo.toml -p snap-loom-task -p snap-loom-io -p snap-loom-core -p snap-loom-executor

check-rust:
    cargo fmt {{ own_packages }} -- --check -l
    cargo clippy -q --workspace --all-features --all-targets --message-format=short -- -D warnings

# The contracts crate has no dependency of any kind: its tree is its own line.
check-contracts:
    test "$(cargo tree -q -p gatotkaca-snap-contracts --edges normal,build,dev --target all --prefix none | wc -l)" -eq 1

# That an error of snap's own is a constant of `contracts::error`: `io::Error::new` and `other` allocate, and those need nobody's.
# That a build on unix takes nothing of Windows (docs/QA.md, R119): no crate of it in the tree of Linux, and no test binary that is a
# whole file for Windows, which unix would build and start empty.
check-systems:
    @found="$(cargo tree -q --workspace -e normal,build,dev --target x86_64-unknown-linux-gnu --prefix none | grep -iE '^(windows|winapi)' | sort -u || true)"; \
    [[ -z "$found" ]] || { echo "FAIL  crates of Windows in a build for Linux: put them under [target.'cfg(windows)'.dependencies]:"; echo "$found"; exit 1; }
    @found="$(grep -lE '^#!\[cfg\(windows\)\]' tests/*.rs */tests/*.rs 2>/dev/null || true)"; \
    [[ -z "$found" ]] || { echo "FAIL  a test binary for one system alone: make it a module of one that each system has (gatotkaca-snap-core/tests/signals/):"; echo "$found"; exit 1; }

check-errors:
    @found="$(grep -rnE '\bError::(new|other)\b' gatotkaca-snap-contracts/src gatotkaca-snap-core/src src || true)"; \
    [[ -z "$found" ]] || { echo "FAIL  use an error of contracts::error:"; echo "$found"; exit 1; }

# That no test is left out in silence: `contracts` and `core` have `test = false`, so a test or an example in their sources would not
# run; a file beside a `main.rs` in `tests/` is only a test if that names it; and the library's files in `tests/runtime/` are modules of
# its test target only if `src/tests.rs` names them.
check-tests:
    @found="$(grep -rnE '#\[test\]|cfg\(test\)|^ *//[/!] *```' gatotkaca-snap-contracts/src gatotkaca-snap-core/src || true)"; \
    [[ -z "$found" ]] || { echo "FAIL  tests of these crates go in tests/:"; echo "$found"; exit 1; }
    @found="$(grep -rnE '#\[test\]' src || true)"; \
    [[ -z "$found" ]] || { echo "FAIL  tests of the library go in tests/:"; echo "$found"; exit 1; }
    @for main in tests/*/main.rs */tests/*/main.rs; do [[ -f "$main" ]] || continue; for file in "${main%main.rs}"*.rs; do name="$(basename "$file" .rs)"; \
        [[ "$name" == main ]] || grep -qx "mod $name;" "$main" || { echo "FAIL  $main does not name $file"; exit 1; }; \
    done; done
    @for file in tests/runtime/*.rs; do grep -q "\"../$file\"" src/tests.rs || { echo "FAIL  src/tests.rs does not name $file"; exit 1; }; done

test-rust:
    cargo test -q --workspace --all-features

# The shim with each of its features alone.
check-shim:
    for feature in fs io-util macros net rt rt-multi-thread sync time; do \
        cargo clippy -q -p tokio --features "$feature" --message-format=short -- -D warnings; \
    done

# tokio's own tests, on the shim.
test-tokio *arguments:
    scripts/test_tokio.sh {{ arguments }}

# The acceptance test: the tests of gatotkaca-web on the shim, compared by name with those that pass on the real tokio. `long`: those it
# marks as ignored, in release mode.
test-web mode="normal" times="1":
    scripts/test_web.sh {{ mode }} {{ times }}

# The tests of gatotkaca-web that have an engine, with their servers on snap's own interface instead of the shim.
test-web-direct mode="normal" times="1":
    scripts/test_web.sh direct {{ mode }} {{ times }}

# Some tests of gatotkaca-web on the shim. The arguments are cargo test's.
test-web-some *arguments:
    scripts/test_web.sh cargo {{ arguments }}

# reqwest on the shim: that it builds, and that its requests arrive.
test-reqwest:
    cd web-tests/reqwest && cargo update -q tokio && ../../scripts/only_the_shim.sh && cargo test -q --target-dir ../../target/reqwest

# salvo on the shim, with the tokio-util and tokio-rustls that go with it: that it compiles with every feature, and answers over TLS.
test-salvo:
    scripts/test_salvo.sh

# Records which tests of gatotkaca-web pass on the real tokio, after it has a new commit.
web-baseline mode="normal":
    scripts/test_web.sh baseline {{ mode }}

# Every test binary over and over, all at once, for what fails once in a thousand runs.
stress seconds="45":
    scripts/repeat_tests.sh {{ seconds }}

# The unsafe code of `task` under Miri, over several thread schedules. Needs a nightly toolchain with the miri component.
miri:
    export MIRIFLAGS="-Zmiri-strict-provenance -Zmiri-symbolic-alignment-check -Zmiri-many-seeds=0..8"; \
    cargo +nightly miri test -q --target-dir target/miri -p gatotkaca-snap-core --test task

# The loom models of the task and the reactor of `core` and of the executor (loom-models/): every order of two operations that race. `full`:
# those of three parties too. No part of `verify`: it is a build of its own, with loom. After a change to `gatotkaca-snap-core/src/task/`, to the
# reactor, or to `src/executor.rs`, `queues.rs`, `block_on.rs` or `cancellation.rs`.
loom tier="small" *filter:
    scripts/loom.sh {{ tier }} {{ filter }}

# The same cases on smol's async-net and on `io` (PARITY.md).
test-parity:
    cd web-tests && cargo test -q --test smol_parity --target-dir ../target/web-tests

# Lint for the systems this one cannot run. No gate asks for it (AGENTS.md, rule 7). Needs their targets in the stable toolchain.
check-cross:
    for target in x86_64-pc-windows-msvc x86_64-unknown-linux-gnu x86_64-unknown-freebsd aarch64-apple-darwin; do \
        cargo +stable clippy -q --workspace --all-features --all-targets --target "$target" --target-dir "target/cross-$target" -- -D warnings & \
        pids="${pids:-} $!"; \
    done; for pid in $pids; do wait "$pid"; done

# That the libraries build with the oldest Rust the runtime interface supports. No gate asks for it (AGENTS.md, rule 7). Needs that one: `rustup toolchain install 1.89.0 --profile minimal`.
check-msrv:
    grep -qx 'rust-version = "1.89"' Cargo.toml || { echo "FAIL  check-msrv builds with 1.89.0, and Cargo.toml declares another rust-version"; exit 1; }
    cargo +1.89.0 check -q --workspace --all-features --target-dir target/msrv

# Snap against the real tokio and smol: speed, then build times. About seven minutes, on a machine that does nothing else.
bench rounds="5":
    python3 -I web-tests/bench/run.py speed {{ rounds }}
    python3 -I web-tests/bench/run.py build {{ rounds }}

# Format one file (.rs or .sh).
format-file file:
    scripts/format_hook.sh "{{ file }}"

fmt-shell:
    {{ shell_files }} | xargs -0 shfmt -w -i 4 -ci

check-shell:
    {{ shell_files }} | xargs -0 shellcheck
    {{ shell_files }} | xargs -0 shfmt -d -i 4 -ci
