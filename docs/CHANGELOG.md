# CHANGELOG

What each tag changed, newest first.

## [Unreleased]

### Added
- The crate `pool`: a growing ring with an owner (`push`, `pop`) and stealers that take half of the jobs at once, the lane table,
  the state word of idle workers and a bitmap, copied from `adaptif-gatotkaca-threadpool` 0.4.0. Its one dependency is `crossbeam-utils`,
  as there. Nothing uses it yet.
- `pool-loom/` and `just loom`: loom models of those queues. `just miri` runs the tests of `pool` too.
- `pool`: `BlockingPool`, the blocking pool of `adaptif-gatotkaca-threadpool` 0.4.0 copied onto those queues, with jobs of the
  caller's own type; its loom models of the worker loop are in `pool-loom/`.
- `pool`: `Sleepers`, the wake protocol of that pool for a scheduler with threads and queues of its own, with loom models.
  `task`: `Slot`, one runnable without a lock.

### Changed
- A reactor for each worker. A worker sleeps in the poller of its own reactor and runs what it sees there; a socket joins a reactor at
  its first wait, a timer the reactor of the thread that sets it. `snap-admin` is gone: no thread polls for the others, and an idle
  runtime wakes nobody. A reactor whose worker stays busy for 500 µs is looked at by another worker: through nested pollers on unix,
  by a sentry on Windows. A thread of pinned tasks has a reactor of its own. A current-thread runtime is polled only inside `block_on`.
- `io`: `Reactors` in the place of `Reactor` (`Reactor::new`, `run` and `stop` are gone), `Parker::park` only parks and
  `park_polling` is for a runtime without workers, timers are named by a `TimerId`, and `Async::new` and `register` no longer add to a
  poller, so what a poller refuses is the error of the first wait. `SnapHandle::reactor` is `SnapHandle::reactors`.
- Blocking calls run on the `BlockingPool` of `pool`, no longer on a `GkThreadPool`. The job is the task itself, so a call
  allocates once instead of twice. The threads are still named `snap-blocking-N`, at most 512, and leave after 10 s idle. The task
  threads are a `GkThreadPool` as before.
- Tasks run on worker threads of the runtime's own, `snap-worker-<i>`, with a lock-free work-stealing scheduler on `pool`: a ring
  for each worker, which grows instead of overflowing at 512, an inject queue for other threads, and the sleepers in one word and
  a bitmap. `snap-task`, the `GkThreadPool`, is gone, and `adaptif-gatotkaca-threadpool` is a dependency without its `pool`
  feature, for one trait.
- The workers start with the runtime, not with the first task, and the runtime joins them at its shutdown. A system that refuses
  one is an error of `SnapRuntime::new`.
- `block_in_place` hands the worker's place to a thread of the blocking pool; the worker's own thread takes it back after the poll.
- A worker looks for events every 61 tasks, not 200. The threads of local tasks are `snap-pinned-<i>`.
- The list of living tasks is in parts with a lock each. The number of a task is unique within its runtime as before, but the
  numbers no longer count up one by one.

## [0.1.0] - 2026-12-26

The first release: `adaptif-gatotkaca-snap`, with its crates `-contracts`, `-task` and `-io`.

### Added
- Workspace, `contracts` crate, rules, documents and recipes.
- License files (`MIT OR Apache-2.0`).
- Dependencies: `adaptif-gatotkaca-runtime` 0.6.0, `adaptif-gatotkaca-threadpool` 0.4.0.
- `PARITY.md`: how smol operates and what snap does.
- The crate `task`: a future, its state and its output in one allocation, adapted from `async-task`. `just miri`.
- `SnapRuntime` and `SnapHandle`: tasks on one pool, blocking calls on another, tasks pinned to a thread, a runtime of the calling
  thread, cancellation tokens, a cooperative budget, graceful and forced shutdown.
- The crate `io`: the reactor, sockets, timers, signals and readiness on one admin thread, adapted from `async-io` and `async-net`.
- The interface `adaptif-gatotkaca-runtime` 0.6.0: `SnapRuntime`, `SnapHandle`, `SnapFs`, `SnapNet`, timers, signals, task-locals. No TLS.
- `just stress`: every test binary over and over, all at once.
- `tokio-shim/`: the part of tokio 1.55's API that `gatotkaca-web` needs, on snap. `just test-tokio` runs tokio's own tests on it, `just
  test-web` those of `gatotkaca-web`; both fail if the real tokio is in the build.
- `SnapRuntime::stop_and_wait`, `SnapHandle::{reactor, is_driven_here}`, `budget::without`.
- `just test-web`: the whole suite of `gatotkaca-web`, the long tests too, compared by name with those that pass on the real tokio.
- `just test-web-direct`: the tests of `gatotkaca-web` that have an engine, HTTP/1 to HTTP/3, with their servers on snap's own interface.
- `just bench`: snap against the real tokio and smol, speed and build times.
- `web-tests/`, `just test-parity`: the same cases on async-net and on snap. `just check-cross`: Windows, Linux and FreeBSD.

### Changed
- The tests of the library, and those of `io`, are one binary each; `just check-tests` sees that none is left out.
- A task woken by a running task runs next on the same thread, after that poll, as in tokio.
- Shutting down a stream twice is no error, as in tokio.
- A thread that waits polls for I/O, timers and signals itself, as in smol; the admin thread steps in when nobody does. A round trip over TCP
  takes 12.8 µs instead of 17.6.
- The workers start with the first task.
- Each worker has a lane of tasks, and the others steal from it. The one queue behind a lock is for overflow and for other threads.

### Fixed
- `task`: an awaiter whose waker panics when woken and again when dropped aborted the process; one whose waker panics when cloned lost
  its wake-up. Both found by tokio's tests.
- A timer or deadline that was set to an earlier time woke its task at once, for nothing. An HTTP/3 server on snap's own interface then now
  and then sent what belongs together in two packets, and a page in Chrome fell silent for 30 s (21 of 100 runs; none of 100 since). Found by
  `just test-web-direct`; the shim did not show it.
- A future dropped by the shutdown finds its runtime (`SnapHandle::try_current`).
- The future of `block_on` has a budget on a runtime with a pool too.

## Retired decisions

None yet.
