# QA: decisions

| Id | Date | Decision | Why |
|---|---|---|---|
| Q1 | 2026-12-26 | Cargo workspace: the library at the root, `contracts/` beside it | contracts must stay free of dependencies, which a separate crate lets the gate check |
| Q2 | 2026-12-26 | license `MIT OR Apache-2.0`, texts as in `adaptif-gatotkaca-threadpool`, a copy in each crate folder | user decision; a published crate carries only the files of its own folder |
| R1 | 2026-12-26 | runtime and thread pool come from crates.io, not local paths | both are published, so the crate builds without sibling checkouts |
| R2 | 2026-12-26 | depend on `adaptif-gatotkaca-runtime` 0.6.0 and `adaptif-gatotkaca-threadpool` 0.4.0 with its default `pool` feature | user decision: the runtime interface and the blocking pool; `pool` is the pool itself |
| R3 | 2026-12-26 | one admin thread (I/O, timers, signals) and two `GkThreadPool`s: one runs async tasks, one runs blocking calls | user decision. Separate pools cannot starve each other, so blocking calls that wait for a task cannot deadlock; one pool with two counted shares would need more code of ours for the same promise |
| R4 | 2026-12-26 | one task thread runs many tasks; waiting tasks sit in a `VecDeque` | user decision |
| R5 | 2026-12-26 | smol's code is adapted onto the standard library; the only smol crate is `polling` | user decision. `polling` brings 5 to 7 third-party crates, `async-io` 15 to 19 and a thread that never stops |
| R6 | 2026-12-26 | networking follows `async-io` and `async-net` to the letter | user decision. The one exception: connect on Windows does not make the socket inheritable (`PARITY.md`, N11) |
| R7 | 2026-12-26 | the crate `task/` may hold unsafe code: `async-task` adapted | user decision: one allocation per task. Its state machine is not generic, so it is compiled once |
| R8 | 2026-12-26 | the acceptance test is `gatotkaca-web`'s own suite, on this runtime | user decision. On real tokio, commit `9983d88`, macOS: 1174 tests pass and 24 are ignored; those 24 pass in release mode |
| R9 | 2026-12-26 | the tests of `task/` are rewritten from async-task's scenarios with gates instead of sleeps | exact and quick, and Miri can run them; `just miri` does, over 8 thread schedules |
| R10 | 2026-12-26 | `io` depends on `rustix` on unix and on `windows-sys` on Windows | connecting without blocking and `SO_REUSEPORT` have no call in std. Both crates are in `polling`'s tree already, so nothing is added; their versions follow `polling`'s |
| R11 | 2026-12-26 | our own signal handler: one byte through a socket pair that is never closed, from a fixed table of 64 | saves `signal-hook-registry`. The handler touches only atomics and `write`; a pair that stays open cannot be closed under it. The limit is 64 runtimes that listen at one time in one process |
| R12 | 2026-12-26 | `web-tests/` is a workspace of its own | its dependencies (`async-net`, later `quinn`, `rustls`, `hyper`) stay out of snap's lock file and gate |
| R13 | 2026-12-26 | futures that wrap another (`Timeout`, `Unconstrained`, task-local `Scope`) box it | pinning it in place needs unsafe code, which this crate forbids, or a dependency. One allocation for each call |
| R14 | 2026-12-26 | a timer polled after the shutdown panics, a socket gives an error | nothing would wake the task any more. The interface's timers have no way to return an error; tokio panics too |
| R15 | 2026-12-26 | `tests/interface.rs` is the interface crate's own test suite, adapted | it is the contract, written by those who own it. Its readiness tests are in `io/tests/readiness.rs`, since they need unsafe code |
