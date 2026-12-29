# Precedence

A request from the user in the conversation wins over this file; do what was asked and say which rule was set aside.
This file wins over any skill. `contracts/AGENTS.md` adds that folder's rules and wins inside it.

**Conflicts.** When two instructions, rules or documents disagree and the order above does not settle it, prefer the
more specific, the newer, the one with a recorded reason, and say which you set aside and why. When they are equal, or
the choice would change a user decision, ask the user. Correct a document that lost because it was stale.

# Description

`adaptif-gatotkaca-snap` is a Rust **library**: a desktop-oriented mock runtime for Gatotkaca products. Its goals, in
order of what shapes the code: compile as fast as possible, use as few dependencies as possible (the standard library
first), and stay correct and robust. `just` runs the checks.

## Taking a request

Identify the context, the goal, the constraints and the acceptance criteria. Do not invent requirements; ask when
ambiguity changes the implementation.

## Docs

Index: `docs/README.md`. `docs/` holds `ARCHITECTURE.md` (as built, now), `GOTCHAS.md`, `QA.md` (decisions that hold,
with reasons), `TODO.md`, `CHANGELOG.md` (changes, tags and retired decisions) and `NOTES.md`. They cover the library and
anything that spans crates. `docs/contracts/` holds the same six for the `contracts` crate alone. Update the document in
the same change as the code. Decision ids are never reused.

### Plans

Every plan is a file in `temporary_planning/<topic>.md` (rule 10). Work that needs a user decision, changes a public
interface or has several phases needs one: status, user decisions, your decisions with reasons, what the code shows,
design, phases with their tests, risks. Wait for the user's go when it holds their decisions.

## Troubleshooting

| Problem | Read |
|---|---|
| A crash, hang or surprise | `docs/GOTCHAS.md`; for contracts, `docs/contracts/GOTCHAS.md` |
| What is pending | `docs/TODO.md`; for contracts, `docs/contracts/TODO.md` |
| Why something is the way it is | `docs/QA.md`; for contracts, `docs/contracts/QA.md` |
| How to use a runtime trait | `adaptif-gatotkaca-runtime`'s `AGENTS.md` (`~/rust-dev/adaptif-gatotkaca-runtime`) |

## Layout

- `src/`: the library, `adaptif-gatotkaca-snap`. `README.md` says what it offers; this file how to develop it.
- `contracts/`: shared structs and traits. Rules: `contracts/AGENTS.md`.
- `task/`: the task, with its unsafe code. Rules: `task/AGENTS.md`.
- `io/`: the reactor, sockets and signals. Rules: `io/AGENTS.md`.
- `timer/`: the timers, `gk-snap-timer`: a timer wheel, for each thread and for all, with its unsafe code. Rules: `timer/AGENTS.md`.
- `tests/runtime/`, `io/tests/reactor/`: one test binary each, a module per subject; a new test file is named in its `main.rs`. A test that
  needs a process of its own (`io/tests/signals.rs`) stays a file of `tests/`. `contracts`, `io`, `task` and `timer` have no tests in `src/`.
- `tokio-shim/`: the part of tokio's API that `gatotkaca-web` and `reqwest` need, on snap. Rules: `tokio-shim/AGENTS.md`.
- `web-tests/`: tests against other projects, a workspace of its own, and `reqwest/` in it another, on the shim. `engine/`: the engine of `gatotkaca-web`'s tests on snap's interface.
  `bench/`: snap against tokio and smol.
- `PARITY.md`: how smol operates and what snap does, row by row.
- `Cargo.toml`: workspace, every dependency version, lint levels.
- `scripts/format_hook.sh`, `Justfile`: the formatter for one file, and the recipes.
- `docs/`: see "Docs". `temporary_planning/`: plans, untracked.

## References

- smol crates, as local clones: `~/rust-dev/smol` (its `AGENTS.md` indexes them and their dependencies). Read only.
  Where there is no clone, the sources that cargo unpacked serve: `~/.cargo/registry/src/*/async-io-2.7.0` and the like, after
  `cargo fetch --manifest-path web-tests/Cargo.toml`.
- Runtime interface: `~/rust-dev/adaptif-gatotkaca-runtime`. Thread pool: `~/rust-dev/adaptif-gatotkaca-threadpool`.

The manifests take these from crates.io, not from the local clones.

## Commands

| Task | Command |
|---|---|
| List the recipes | `just --list` |
| Build | `just build` |
| Format everything | `just fmt` |
| Format one file | `just format-file <file>` |
| Format check, lint, contracts dependency rule | `just check` |
| Tests | `just test` |
| What fails once in a thousand runs, before a phase ends | `just stress` |
| Unsafe code of `task/` and `timer/`, after a change to it | `just miri` |
| `io/` against the real async-net, after a change to it | `just test-parity` |
| `tokio-shim/` against tokio's own tests and files, after a change to it | `just test-tokio`, `just check-vendored` |
| The acceptance test: `gatotkaca-web` on the shim, by name (rule 11) | `just test-web`, `just test-web long` |
| `reqwest` on the shim: that it builds, and that its requests arrive; after a change to `tokio-shim/` | `just test-reqwest` |
| Its tests that have an engine, with their servers on snap's own interface | `just test-web-direct`, `just test-web-direct long` |
| Some of its tests, to look into a failure | `just test-web-some <arguments of cargo test>` |
| After a new commit of `gatotkaca-web`: what passes on the real tokio | `just web-baseline`, `just web-baseline long` |
| Speed and build times against the real tokio and smol, on an idle machine | `just bench` |
| That it compiles for Windows, Linux, FreeBSD and macOS, before a phase ends; how the poller behaves there is left to `mio` (R92) | `just check-cross` |
| The MSRV of rule 7, before a phase ends | `just check-msrv` |
| **Done gate, before saying work is done** | `just verify` |

## Skills

Guidance pages live in the gatotkaca skills academy, a separate checkout; nothing is copied here. A page is applied in
the session by reading it. Find the academy with `git config --get gatotkaca.academy` (or `$GATOTKACA_ACADEMY`), then
`<academy>/scripts/guide.sh skills .` lists which page fits which change, and `<academy>/scripts/router.sh <words>`
finds sections for a task. Before porting code from another project, read `<academy>/general/modernization/porting.md`.
This file and the nested one decide the rules; a page never outranks them.

## Tools

`rg` and `fd` to search, `jq` and `yq` for one field of a manifest, `git --no-pager diff --stat` before a whole diff,
`just` for every workflow, `shellcheck` and `shfmt` on shell scripts.

## Formatting and lint

After editing a file run `just format-file <file>`; do not hand-format. Configuration: `rustfmt.toml`, `[workspace.lints]`
in `Cargo.toml`, `.editorconfig`. Change a rule there, with the reason as a comment.

## Rules

User decisions (2026-12-26) unless marked otherwise.

1. **Fewest dependencies, fastest compile.** Use the standard library where it can do the job. Every new dependency,
   feature, proc macro or build script needs its reason in `docs/QA.md` (`docs/contracts/QA.md` for contracts),
   dev-dependencies included. Turn off default features that are not used.
2. **Standard library first, then smol's code adapted to it.** No smol crate is a dependency. What polls the OS is
   `mio` (user, 2026-12-29: `docs/QA.md`, R92). `PARITY.md` lists how smol behaves and what snap does; adapted code is named in `NOTICE`, and in that of `task/`, `io/` or `timer/`, which are published on their own.
3. **Fixed choices.** The runtime interface is `adaptif-gatotkaca-runtime`. Threads: two pools of `adaptif-gatotkaca-threadpool`,
   one for async tasks and one for blocking calls. As in smol, a thread that waits polls for I/O and signals itself, and one
   admin thread does so when nobody else does (user, 2026-12-26: `PARITY.md`, T1, T2, T5).
   Timers are not smol's (user, 2026-12-29: `docs/QA.md`, R96): a timer wheel for each thread, driven by its polls, for timeouts of sockets,
   and one on a timer thread that waits with `mio`, for the rest.
4. **No unsafe code** unless justified, and then only in a crate made for that purpose: `task/` (adapted from
   `async-task`), `io/`, `timer/` (`docs/QA.md`, R95), and the vendored files of `tokio-shim/`. Every other crate forbids it. Such a crate declares its own `[lints]` table with `unsafe_op_in_unsafe_fn`,
   `undocumented_unsafe_blocks` and `missing_safety_doc` denied, and records the justification in `docs/QA.md`.
5. **No `unwrap`** without a strong justification, written as `#[allow(clippy::unwrap_used, reason = "...")]`.
   `expect` is held to the same rule (setup choice, not the user's words).
6. **Versions are declared once**, in `[workspace.dependencies]`.
7. **MSRV is 1.89**, the runtime interface's.
8. Run `just verify` before saying work is done, and report its real result.
9. **Commit at the end of every phase** of a plan (user, 2026-12-26), so changes are easy to follow: one phase, one commit,
   with `just verify` passing. Other commits, tags and pushes only when asked. Add the `docs/CHANGELOG.md` entry before any
   tag.
10. **Every plan is written in `temporary_planning/<topic>.md`**, whatever its size and whichever tool made it. The folder is
    never tracked by git: do not `git add -f` it or remove it from `.gitignore`.
11. **The compatibility target is `gatotkaca-web`** (`~/rust-dev/gatotkaca-web`), for HTTP/1, HTTP/2 and HTTP/3, and nothing
    broader. The acceptance criterion: its whole test suite passes on this runtime (`just test-web`), unmodified. Its test
    cases may be borrowed; that repository is never edited from here. Do not add a tokio API or a feature that this target
    does not need, unless the user asks. Asked for (user, 2026-12-27): what `reqwest` needs to build and run (`docs/QA.md`, R90).
12. **Networking follows smol to the letter**: the behaviour of `async-io` and `async-net`, quirks included. Only what the
    runtime interface demands may sit on top, and `mio` underneath (rule 2). A difference needs the user's decision, recorded in `docs/QA.md`.
13. **Port the features, not the bugs** (user, 2026-12-26), networking included. A bug found in the original is fixed here, gets
    its row in `PARITY.md` with what goes wrong there, and is named in the report. In doubt whether it is a bug: ask.
14. **No CI workflow.** GitHub Actions is strictly forbidden in this repository, and so is the configuration of any other
    hosted CI (user, 2026-12-27): no `.github/workflows/`, no file that makes a service build or test a push. The gates are
    the `just` recipes, run on our own machines.
