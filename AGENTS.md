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
- `io/`: the reactor, sockets, timers and signals. Rules: `io/AGENTS.md`.
- `pool/`: the lock-free queues, with their unsafe code: the ring of a worker, the lanes and the idle word of a pool, the sleepers of the scheduler; and the blocking pool on them. Rules: `pool/AGENTS.md`.
- `pool-loom/`: the loom models of `pool/`, a workspace of its own (`docs/QA.md`, R34).
- `tests/runtime/`, `io/tests/reactor/`, `pool/tests/pool/`: one test binary each, a module per subject; a new test file is named in its `main.rs`. A test that
  needs a process of its own (`io/tests/signals.rs`) stays a file of `tests/`. `contracts`, `io`, `pool` and `task` have no tests in `src/`.
- `tokio-shim/`: the part of tokio's API that `gatotkaca-web` needs, on snap. Rules: `tokio-shim/AGENTS.md`.
- `web-tests/`: tests against other projects, a workspace of its own. `engine/`: the engine of `gatotkaca-web`'s tests on snap's interface.
  `bench/`: snap against tokio and smol.
- `PARITY.md`: how smol operates and what snap does, row by row.
- `Cargo.toml`: workspace, every dependency version, lint levels.
- `scripts/format_hook.sh`, `Justfile`: the formatter for one file, and the recipes.
- `docs/`: see "Docs". `temporary_planning/`: plans, untracked.

## References

- smol crates, as local clones: `~/rust-dev/smol` (its `AGENTS.md` indexes them and their dependencies). Read only.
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
| Unsafe code of `task/` and `pool/`, after a change to either | `just miri` |
| The loom models of `pool/`, after a change to it (not part of `just verify`) | `just loom` |
| `io/` against the real async-net, after a change to it | `just test-parity` |
| `tokio-shim/` against tokio's own tests and files, after a change to it | `just test-tokio`, `just check-vendored` |
| The acceptance test: `gatotkaca-web` on the shim, by name (rule 11) | `just test-web`, `just test-web long` |
| Its tests that have an engine, with their servers on snap's own interface | `just test-web-direct`, `just test-web-direct long` |
| Some of its tests, to look into a failure | `just test-web-some <arguments of cargo test>` |
| After a new commit of `gatotkaca-web`: what passes on the real tokio | `just web-baseline`, `just web-baseline long` |
| Speed and build times against the real tokio and smol, on an idle machine | `just bench` |
| Windows, Linux and FreeBSD, before a phase ends | `just check-cross` |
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
2. **Standard library first, then smol's code adapted to it.** A smol crate itself is a dependency only for polling the OS
   (`polling`). `PARITY.md` lists how smol behaves and what snap does; adapted code is named in `NOTICE`, and in that of `task/`, `io/` or `pool/`, which are published on their own.
3. **Fixed choices.** The runtime interface is `adaptif-gatotkaca-runtime`. Threads: n worker threads of the runtime's own for async
   tasks, with a work-stealing scheduler, and one pool for blocking calls, both on `pool/`, a copy of the queues of
   `adaptif-gatotkaca-threadpool` (user, 2026-12-26: `docs/QA.md`, R39, R41). Each worker has a reactor of its own and sleeps in its
   poller, so an event wakes one thread; no thread polls for the others, and nothing ticks while the runtime is idle (user,
   2026-12-26: `PARITY.md`, T1, T5, T7; `docs/QA.md`, R49 to R58).
4. **No unsafe code** unless justified, and then only in a crate made for that purpose: `task/` (adapted from
   `async-task`), `io/`, `pool/` (copied from `adaptif-gatotkaca-threadpool`), and the vendored files of `tokio-shim/`. Every other crate forbids it. Such a crate declares its own `[lints]` table with `unsafe_op_in_unsafe_fn`,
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
    does not need, unless the user asks.
12. **Networking follows smol to the letter**: the behaviour of `async-io` and `async-net`, quirks included. Only what the
    runtime interface demands may sit on top. A difference needs the user's decision, recorded in `docs/QA.md`.
13. **Port the features, not the bugs** (user, 2026-12-26), networking included. A bug found in the original is fixed here, gets
    its row in `PARITY.md` with what goes wrong there, and is named in the report. In doubt whether it is a bug: ask.
