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
- `web-tests/`, `just test-parity`: the same cases on async-net and on snap. `just check-cross`: Windows, Linux and FreeBSD.

## Retired decisions

None yet.
