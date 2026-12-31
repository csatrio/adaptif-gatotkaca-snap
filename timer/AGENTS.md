# timer

Scope: `gk-snap-timer`. The root `AGENTS.md` applies as well.

- **What drives the timers, not the timers.** The wheel and its future are `adaptif-gatotkaca-timers` (`docs/QA.md`, R112), which has no thread, clock or way
  of waiting. Its repository is `~/rust-dev/adaptif-gatotkaca-timers`; a bug in the wheel is fixed there. Nothing of snap is used here; `mio`
  is, by `src/global.rs` alone.
- **Two scopes** (`docs/QA.md`, R96): a local timer is in the wheel of the thread that polls it, a global one in that of the timer thread.
  Only the thread itself puts timers into its local wheel, so that one needs no notification but that of the threads that look after it. Whoever makes a thread poll holds a
  `LocalDriver`, heeds `local::next_wake` when it waits, and calls `local::process` after its polls; before it blocks it calls `local::suspend`.
  If it does not come back from a poll, the thread of the `GlobalTimer` steps in (`src/watch.rs`; R110): so any thread may process a local wheel.
  In snap `io`'s `Parker` does so, and `src/executor.rs` after each task and in `block_in_place`.
- **No unsafe code.** The timer of the wheel is boxed in `Timer`, since pinning it in place would need some.
- A local wheel is given its waker once, by `poll_timers` when it is made; after that only `fire_due` is called on it, which leaves the waker in place.
- `TimerPanics`, the wakers that panicked, is dropped: the panic hook has told of them, and all others were woken. Each place says so.
- `src/timer.rs`: `Timer`, which changes wheels. `src/local.rs`: the wheel of a thread. `src/global.rs`: the timer thread. `src/watch.rs`: how that
  helps threads that are late.
