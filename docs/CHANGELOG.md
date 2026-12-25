# CHANGELOG

What each tag changed, newest first.

## [Unreleased]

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
- `web-tests/`, `just test-parity`: the same cases on async-net and on snap. `just check-cross`: Windows, Linux and FreeBSD.

### Changed
- A task woken by a running task runs next on the same thread, after that poll, as in tokio.
- Shutting down a stream twice is no error, as in tokio.

### Fixed
- `task`: an awaiter whose waker panics when woken and again when dropped aborted the process; one whose waker panics when cloned lost
  its wake-up. Both found by tokio's tests.
- A future dropped by the shutdown finds its runtime (`SnapHandle::try_current`).
- The future of `block_on` has a budget on a runtime with a pool too.

## Retired decisions

None yet.
