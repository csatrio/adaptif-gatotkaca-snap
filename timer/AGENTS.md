# timer

Scope: `gk-snap-timer`. The root `AGENTS.md` applies as well.

- The timer wheel of monoio-gatotkaca, which is tokio's, for a runtime whose tasks and whose poller change threads (`NOTICE`). `PARITY.md`
  says what is the same and what differs. Nothing of snap is used here; `mio` is, by `src/global.rs` alone.
- **Two scopes** (`docs/QA.md`, R96): a local timer is in the wheel of the thread that polls it, a global one in that of the timer thread.
  Only the thread itself puts timers into its local wheel, so that one needs no notification but that of the threads that look after it. Whoever makes a thread poll holds a
  `LocalDriver`, heeds `local::next_wake` when it waits, and calls `local::process` after its polls; before it blocks it calls `local::suspend`.
  If it does not come back from a poll, the thread of the `GlobalTimer` steps in (`src/watch.rs`; R110): so any thread may process a local wheel.
  In snap `io`'s `Parker` does so, and `src/executor.rs` after each task and in `block_in_place`.
- **Unsafe is allowed here**, with a `// SAFETY:` comment on every block. The lists hold bare pointers into the timers.
- **Everything in an entry is written under the lock of the wheel**, and no waker is woken or dropped under it. The rules are at the top of
  `src/entry.rs`; a change there needs `just miri`.
- `src/list.rs`: the linked list. `src/level.rs`, `src/wheel.rs`: ticks and slots, without a clock. `src/entry.rs`: the state of a timer.
  `src/driver.rs`: `TimerWheel`, the lock and the clock. `src/timer.rs`: `Timer`, the owner's side. `src/local.rs`, `src/global.rs`: who drives
  a wheel.
- `tests/wheel.rs` compares random operations with a plain map: a change to the arithmetic is judged by it.
