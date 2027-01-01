# Precedence

A request from the user in the conversation wins over this file; do what was asked and say which rule was set aside.
This file wins over any skill. `gatotkaca-snap-contracts/AGENTS.md` adds that folder's rules and wins inside it.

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
- `gatotkaca-snap-contracts/`: shared structs and traits. Rules: `gatotkaca-snap-contracts/AGENTS.md`.
- `gatotkaca-snap-core/`: the reactor, sockets and signals; its module `timer` (`src/timer/`), what drives the timers of `adaptif-gatotkaca-timers`: each thread its own, a timer thread
  the rest (user, 2027-01-01: `docs/QA.md`, R116); and its module `task` (`src/task/`), the task, adapted from async-task, with its unsafe code. Rules: `gatotkaca-snap-core/AGENTS.md`.
- `src/net/`: the sockets, a file for each kind. A method named as in std gets a step in `tests/runtime/as_std/scenarios.rs`, which runs on std and on snap.
- `tests/runtime/`: the library's tests, a module per subject, compiled as modules of its own test target by `src/tests.rs` under `cfg(test)` (there is no `main.rs`; a
  new test file is named in `src/tests.rs`). `gatotkaca-snap-core/tests/reactor/` and `gatotkaca-snap-core/tests/timer/`: one test binary each, a module per subject;
  a new test file is named in its `main.rs`. A test that needs a process of its own gets a binary of its own: `gatotkaca-snap-core/tests/signals/`, with a module for
  each system (`unix`, `windows`), of which only that of the system is compiled. `gatotkaca-snap-core/tests/task.rs` tests the task. `contracts`, `core` and the library
  have no tests in `src/`; `src/tests.rs` only names those modules, and the hooks that the tests use in the library are under `cfg(test)`.
- `tokio-shim/`: the package `tokio`: snap as the runtime under `adaptif-gatotkaca-tokio-shim`, the part of tokio's API that `gatotkaca-web` and
  `reqwest` and `salvo` need. That crate is `core/` of `~/rust-dev/adaptif-gatotkaca-tokio-shim`, and knows nothing of snap. Rules: `tokio-shim/AGENTS.md`.
- `web-tests/`: tests against other projects, a workspace of its own, and `reqwest/` and `salvo/` in it two others, on the shim. `engine/`: the engine of `gatotkaca-web`'s tests on snap's interface.
  `bench/`: snap against tokio and smol.
- `loom-models/`: loom models of the task and the reactor of `gatotkaca-snap-core` and of the executor of the library, a workspace of its own (`docs/QA.md`, R117, R118). Its `task/`, `io/` and
  `executor/` compile the shipped files by `#[path]`, beside a `sync` (for the library: `primitives`) with loom's types; `src/models/` has the models. `core/` joins the task and the reactor under
  the name of `gatotkaca-snap-core` for the executor's models. Rules: `loom-models/AGENTS.md`.
- `PARITY.md`: how smol operates and what snap does, row by row.
- `Cargo.toml`: workspace, every dependency version, lint levels.
- `scripts/format_hook.sh`, `Justfile`: the formatter for one file, and the recipes.
- `docs/`: see "Docs". `temporary_planning/`: plans, untracked.

## References

- smol crates, as local clones: `~/rust-dev/smol` (its `AGENTS.md` indexes them and their dependencies). Read only.
  Where there is no clone, the sources that cargo unpacked serve: `~/.cargo/registry/src/*/async-io-2.7.0` and the like, after
  `cargo fetch --manifest-path web-tests/Cargo.toml`.
- Runtime interface: `~/rust-dev/adaptif-gatotkaca-runtime`. Thread pool: `~/rust-dev/adaptif-gatotkaca-threadpool`. Timers: `~/rust-dev/adaptif-gatotkaca-timers`.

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
| Unsafe code of `gatotkaca-snap-core/src/task/`, after a change to it | `just miri` |
| Every order of the operations that race in `gatotkaca-snap-core/src/task/`, in the reactor of `gatotkaca-snap-core/` and in the executor (`src/executor.rs`, `queues.rs`, `block_on.rs`, `cancellation.rs`), after a change to any; before a release, with those of three parties | `just loom`, `just loom full` |
| `gatotkaca-snap-core/` against the real async-net, after a change to it | `just test-parity` |
| `tokio-shim/` against the own tests of tokio and tokio-util, after a change to it or to `adaptif-gatotkaca-tokio-shim` | `just test-tokio` |
| The acceptance test: `gatotkaca-web` on the shim, by name (rule 11) | `just test-web`, `just test-web long` |
| `reqwest` on the shim: that it builds, and that its requests arrive; after a change to `tokio-shim/` | `just test-reqwest` |
| `salvo` on the shim, with the `tokio-util` and `tokio-rustls` that go with it: that it compiles with every feature, that no method calls itself, and that it answers over TLS; after a change to `tokio-shim/` or to that repository | `just test-salvo` |
| Its tests that have an engine, with their servers on snap's own interface | `just test-web-direct`, `just test-web-direct long` |
| Some of its tests, to look into a failure | `just test-web-some <arguments of cargo test>` |
| After a new commit of `gatotkaca-web`: what passes on the real tokio | `just web-baseline`, `just web-baseline long` |
| Speed and build times against the real tokio and smol, on an idle machine | `just bench` |
| Only when the user asks, never as a condition (rule 7): that it compiles for other systems, or with Rust 1.89 | `just check-cross`, `just check-msrv` |
| **Done gate, before saying work is done** | `just verify` |

## Skills

Guidance pages live in the gatotkaca skills academy, a separate checkout; nothing is copied here. A page is applied in
the session by reading it. Find the academy with `git config --get gatotkaca.academy` (or `$GATOTKACA_ACADEMY`), then
`<academy>/scripts/guide.sh skills .` lists which page fits which change, and `<academy>/scripts/router.sh <words>`
finds sections for a task. Before porting code from another project, read `<academy>/general/modernization/porting.md`.
This file and the nested one decide the rules; a page never outranks them.

## Bug hunting

Rule 15 says when. A round covers every crate, and looks for four things: locks, races, use after free, silent failures.

**Method**

1. Read the academy's `rust/silent-failure-hunter.md` with `general/silent-failure-hunter.md`, and `rust/concurrency/lock-free-reviewer.md`;
   `general/code-simplifier.md` for the fixes.
2. Read the files below whole, not by search. For each pair of operations that can overlap, walk both orders.
3. A suspect becomes a bug with a test that fails or hangs on the code as it is. Write that test first, with a time limit, so that a hang is a
   failure. What was only read, and not reproduced, is reported as such.
4. Fix it, see the test pass, and run `just verify`, `just stress`, and the recipe of each crate that was touched ("Commands"). A race in `task`, in the reactor or in the executor gets a model
   in `loom-models/` that fails on the code as it was.
5. A bug gets its line in `docs/CHANGELOG.md`, and a row in `docs/GOTCHAS.md` if its symptom is far from its cause; one that smol has, too, in
   `PARITY.md` (rule 13). What stays open goes to `docs/TODO.md`.

**Where to look**

| Area | Files | Ask |
|---|---|---|
| Task state and memory | `gatotkaca-snap-core/src/task/raw.rs`, `cell.rs`, `local.rs` | who owns the future, the output and the awaiter in each state; who frees |
| Timer threads | `gatotkaca-snap-core/src/timer/global.rs`, `local.rs`, `watch.rs`, and `src/timers.rs`; the wheel is hunted in its own repository | does whoever waits hear of an earlier timer; what ends the thread |
| Reactor | `gatotkaca-snap-core/src/reactor.rs`, `source.rs`, `driver.rs`, `readiness.rs` | is every waiter armed, woken or told of an error; what runs under `sources` |
| Descriptors and signals | `gatotkaca-snap-core/src/poller.rs`, `sys.rs`, `connect.rs`, `signals.rs` | does the source leave the poller before it is closed; is the handler async-signal-safe |
| Calls with a limit | `src/net/shared.rs` | does the limit count from the start of the call; does a duplicate share it; who wakes a call whose limit is over, or whose runtime ended |
| Buffers | `gatotkaca-snap-core/src/buf.rs`, `src/fs.rs` (`with_spare`, `fill_spare`) | is a byte counted that nobody wrote; what does the buffer hold after an error |
| Scheduling | `src/executor.rs`, `queues.rs`, `block_on.rs`, `context.rs` | who runs a task that was just queued, for each `Kind` of thread and both flavours |
| Shutdown | `src/runtime.rs`, `executor.rs` (`stop`, `drain`), `cancellation.rs` | is every task dropped and every waiter woken, also one that comes while it runs |
| The shim | `tokio-shim/src/`; in the repository of `adaptif-gatotkaca-tokio-shim`, `core/src/sync/`, `net/`, `fs.rs`, `task/` | permits given back, wakers of dropped futures; tokio's own files only by its `just check-core` |

**What earlier rounds taught** (2026-12-29 and 30). Keep to these in new code, and look for breaches first:

- **A waker is foreign code.** Take it out under the lock, and wake or drop it after every lock is released. Once the queues are closed, waking
  a task drops it on the spot, with its sockets and timers.
- **A waker may panic, when woken and when dropped.** One that does must not stop the others, a thread that others depend on, or a shutdown.
- **"Another thread looks at the queue next" holds for one kind of thread only.** Leave out a wake-up for exactly that `Kind`, never for "any
  worker". A new kind of thread, or a new use of one, needs each match on `Kind` looked at again.
- **What was queued for a thread that never starts is cancelled.** Starting a thread, or a pool, can fail, and a job can be dropped by a pool that
  was shut down.
- **A task without a thread goes to a thread that exists** (user, 2026-12-30: `docs/QA.md`, R111). When the system refuses threads, a new one, of std's or of a pool, is
  refused as well. But the blocking pool always keeps one alive: while every worker is blocked and cannot be replaced, it runs the waiting tasks (`Executor::stand_in`).
  Before a hang is called unsolvable for want of a thread, list the threads that are alive: `snap-blocking`, `snap-task`, `snap-timer`, `snap-admin`, and the one that waits.
- **A thread that is borrowed is given back.** The one of the blocking pool may be the only one that blocking calls have: it runs a bounded number of tasks, queues
  behind those calls, and stops once a worker no longer blocks. "Gave its place away" is not "blocks" (`Roles::away`): who is on the way back needs no stand-in.
- **A wait that was refused leaves nothing behind.** A waker that stays makes the next one believe that the poller was asked. If asking again
  fails for those who still wait, wake them: they get the error.
- **The turn to poll is a lock, too.** Whoever wakes in it waits for no thread that may want it. The same goes for every `join` that a destructor
  makes: ask on which thread it can run.
- **A thread that waits may be the one that has to do the work.** Who waits on a current-thread runtime runs its tasks, also inside of another
  wait of the same thread.
- **What is put into a list for the time of a wait is taken out when the wait ends**, however it ends.
- **`let _ =`, `.ok()` and `drop(...)` of a result say in a comment who else hears of the failure**, or why nobody needs to.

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
   `mio` (user, 2026-12-29: `docs/QA.md`, R92). `PARITY.md` lists how smol behaves and what snap does; adapted code is named in `NOTICE`, and in that of `gatotkaca-snap-core/`, which is published on its own.
3. **Fixed choices.** The runtime interface is `adaptif-gatotkaca-runtime`. Threads: two pools of `adaptif-gatotkaca-threadpool`,
   one for async tasks and one for blocking calls. As in smol, a thread that waits polls for I/O and signals itself, and one
   admin thread does so when nobody else does (user, 2026-12-26: `PARITY.md`, T1, T2, T5).
   Timers are not smol's but those of `adaptif-gatotkaca-timers` (user, 2026-12-29 and 31: `docs/QA.md`, R96, R114), and only its types: a timer wheel for each thread, driven by its polls, for timeouts of sockets,
   and one on a timer thread that waits with `mio`, for the rest.
4. **No unsafe code** unless justified, and then only in a crate made for that purpose: `gatotkaca-snap-core/`, the task of its module `task`
   (adapted from `async-task`) and its reactor; its module `timer` forbids it again (`#![forbid(unsafe_code)]`, R116). Every other crate forbids it, but for the names that `tokio!` exports in `tokio-shim/` (R104). Such a crate declares its own `[lints]` table with `unsafe_op_in_unsafe_fn`,
   `undocumented_unsafe_blocks` and `missing_safety_doc` denied, and records the justification in `docs/QA.md`.
5. **No `unwrap`** without a strong justification, written as `#[allow(clippy::unwrap_used, reason = "...")]`.
   `expect` is held to the same rule (setup choice, not the user's words).
6. **Versions are declared once**, in `[workspace.dependencies]`.
7. **Linux is what counts** (user, 2026-12-30). That it works on Windows, macOS and FreeBSD is a bonus: code for them stays, but no phase, bug hunt or release waits
   for a check there. The same goes for the oldest Rust: `rust-version` is 1.89, the runtime interface's, and nothing checks it.
   A build on unix takes nothing of Windows (user, 2027-01-01: `docs/QA.md`, R119): its crates under `[target.'cfg(windows)'.dependencies]`, its code under `#[cfg(windows)]`, and no test
   binary for it alone. `just check` looks.
8. Run `just verify` before saying work is done, and report its real result.
9. **Commit at the end of every phase** of a plan (user, 2026-12-26), so changes are easy to follow: one phase, one commit,
   with `just verify` passing. Other commits, tags and pushes only when asked. Add the `docs/CHANGELOG.md` entry before any
   tag.
10. **Every plan is written in `temporary_planning/<topic>.md`**, whatever its size and whichever tool made it. The folder is
    never tracked by git: do not `git add -f` it or remove it from `.gitignore`.
11. **The compatibility target is `gatotkaca-web`** (`~/rust-dev/gatotkaca-web`), for HTTP/1, HTTP/2 and HTTP/3, and nothing
    broader. The acceptance criterion: its whole test suite passes on this runtime (`just test-web`), unmodified. Its test
    cases may be borrowed; that repository is never edited from here. Do not add a tokio API or a feature that this target
    does not need, unless the user asks. Asked for: what `reqwest` needs to build and run (user, 2026-12-27: `docs/QA.md`, R90), and `salvo` (user, 2026-12-30: R107).
12. **Networking follows smol to the letter**: the behaviour of `async-io` and `async-net`, quirks included. Only what the
    runtime interface demands may sit on top, and `mio` underneath (rule 2). The calls of `src/net/` that are named as in std follow std instead (user, 2026-12-29: `docs/QA.md`, R101). A difference needs the user's decision, recorded in `docs/QA.md`.
13. **Port the features, not the bugs** (user, 2026-12-26), networking included. A bug found in the original is fixed here, gets
    its row in `PARITY.md` with what goes wrong there, and is named in the report. In doubt whether it is a bug: ask.
14. **No CI workflow.** GitHub Actions is strictly forbidden in this repository, and so is the configuration of any other
    hosted CI (user, 2026-12-27): no `.github/workflows/`, no file that makes a service build or test a push. The gates are
    the `just` recipes, run on our own machines.
15. **Hunt for bugs in every crate** (user, 2026-12-29), as "Bug hunting" says: when asked, and before a release. A change to one of the areas
    in its table is checked against that row and the lessons before the work is called done.
16. **Errors of our own are constants** (user, 2026-12-29: `docs/QA.md`, R103): a variant of `contracts::error::SnapError`, never `io::Error::new` or
    `io::Error::other`. `just check` looks for them. An error of the system goes on as it is.
