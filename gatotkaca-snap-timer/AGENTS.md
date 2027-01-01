# timer

Scope: `gatotkaca-snap-timer`. The root `AGENTS.md` applies as well.

- **What drives the timers, not the timers.** The wheel and its future are `adaptif-gatotkaca-timers` (`docs/QA.md`, R114), which has no thread, clock or way
  of waiting. Its repository is `~/rust-dev/adaptif-gatotkaca-timers`; a bug in the wheel is fixed there. Nothing of snap is used here; `mio`
  is, by `src/global.rs` alone.
- **No type of our own for a timer, a handle, a deadline or an error**: they are those of that crate, re-exported as `shared`, so that runtimes can put their timers into each other's
  wheels. Ours are `TimerThread`, an engine, `GlobalTimer`, its name, and `TimerScope`, a choice: that crate has no engine. They implement its contracts (user, 2026-12-31):
  `GlobalTimer` is a `TimerGlobal`, `LocalDriver` a `TimerLocal`. The wheel keeps one waker, so `GlobalTimer::poll_timers` gives it one that wakes the timer thread too; never forward it
  as it is. `tests/timer/contracts.rs` knows the traits alone.
- **The readme of that crate is the reference for how a wheel is driven** (user, 2026-12-31). `src/global.rs` is its "Engine 2", `src/local.rs` its "Engine 1", `src/watch.rs` its
  "Helping a late driver".
- **No lock here** (user, 2026-12-31): the wheel has the one that is needed. The timer thread owns its wheel and its list of the wheels it helps with; others send it theirs.
- **A local timer is made with `GlobalTimer::timer_in`, where it is polled, and `settle`d before each later poll and each reset.** Not made global and then moved: that
  changes counts which all threads share. Only the thread itself may set timers of its wheel: nobody else would tell it, or the timer thread.
- **Two scopes** (`docs/QA.md`, R96): a local timer is in the wheel of the thread that polls it, a global one in that of the timer thread.
  Only the thread itself puts timers into its local wheel, so that one needs no notification but that of the threads that look after it. Whoever makes a thread poll holds a
  `LocalDriver`, heeds `local::next_wake` when it waits, and calls `local::process` after its polls; before it blocks it calls `local::suspend`.
  If it does not come back from a poll, the `TimerThread` steps in (`src/watch.rs`; R110): so any thread may process a local wheel.
  In snap `io`'s `Parker` does so, and `src/executor.rs` after each task and in `block_in_place`.
- **No unsafe code.** Whoever has a timer boxes it, or pins it with `pin!`.
- A local wheel is given its waker once, by `poll_timers` when it is made; after that snap calls only `fire_due` on it, which leaves the waker in place. `LocalDriver::poll_timers` puts one there that does the same, and wakes the driver.
- `TimerPanics`, the wakers that panicked, is dropped: the panic hook has told of them, and all others were woken. Each place says so.
- `src/local.rs`: the wheel of a thread, and what `GlobalTimer::settle` does. `src/global.rs`: the timer thread. `src/watch.rs`: how that
  helps threads that are late.
