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
check: check-rust check-contracts check-shell

# Tests.
test: test-rust

# The done gate: run before declaring work finished.
verify: check test

build:
    cargo build -q --workspace

fmt-rust:
    cargo fmt --all

check-rust:
    cargo fmt --all -- --check -l
    cargo clippy -q --workspace --all-targets --message-format=short -- -D warnings

# The contracts crate has no dependency of any kind: its tree is its own line.
check-contracts:
    test "$(cargo tree -q -p adaptif-gatotkaca-snap-contracts --edges normal,build,dev --target all --prefix none | wc -l)" -eq 1

test-rust:
    cargo test -q --workspace

# The unsafe code of `task` under Miri, over several thread schedules. Needs a nightly toolchain with the miri component.
miri:
    MIRIFLAGS="-Zmiri-strict-provenance -Zmiri-symbolic-alignment-check -Zmiri-many-seeds=0..8" cargo +nightly miri test -q -p adaptif-gatotkaca-snap-task --test task --target-dir target/miri

# Format one file (.rs or .sh).
format-file file:
    scripts/format_hook.sh "{{ file }}"

fmt-shell:
    {{ shell_files }} | xargs -0 shfmt -w -i 4 -ci

check-shell:
    {{ shell_files }} | xargs -0 shellcheck
    {{ shell_files }} | xargs -0 shfmt -d -i 4 -ci
