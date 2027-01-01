# core

Scope: `gatotkaca-snap-core`. The root `AGENTS.md` applies as well. The reactor and the modules `timer` and `task` are here.

- **Networking follows smol to the letter** (rule 12). `reactor.rs` and `source.rs` are adapted from async-io 2.7.0, `socket.rs` and
  `connect.rs` from it and from async-net 2.0.0 (`NOTICE`). The rows R1 to R13 and N1 to N14 of `PARITY.md` say what is the same. Read the
  original beside a change: `~/rust-dev/smol/async-io/src/reactor.rs`.
- **`mio` is used in `poller.rs` and `sys.rs` alone** (`docs/QA.md`, R92), and in `timer/global.rs`, for the wait of the timer thread. It is edge-triggered, and the rest relies on smol's one-shot
  semantics: every wait that begins has to call `Poller::arm`, which registers the source again and so asks for the state of the moment.
  Never leave that out because the source "is registered already": what was ready before is then not reported.
- **Unsafe is allowed here**, with a `// SAFETY:` comment on every block. Keep it out of `reactor.rs`: the calls that need it are in
  `buf.rs`, `poller.rs`, `source.rs`, `socket.rs`, `connect.rs`, `options.rs`, `signals.rs` and `sys.rs`.
- **`options.rs` sets the options of `contracts::socket`.** The numbers are `libc`'s and `windows-sys`'s. An option gets a line in each `match`, and a case in
  `tests/reactor/options.rs`, which reads it back. Those that need a right are only read back as root of a namespace:
  `unshare -rn sh -c 'ip link set lo up; cargo test --offline -p gatotkaca-snap-core --test reactor options'`. `connect.rs` takes the steps of std's
  `bind` with the options in between; without an option it calls std's.
- **`buf.rs` receives into memory that was never written** (`docs/QA.md`, R98). A buffer's length grows by the count that the system returned,
  and by nothing else. A `BufMut` is foreign code: call it under no lock. A `Vec` without room makes some as a `BufMut`, where the interface
  wants none: the library's `with_spare` sees to that.
- Whoever holds the `Turn` polls: a thread that waits in a `Parker`, or the one in `Reactor::run` when nobody else does (`driver.rs`, from
  async-io's). Before it waits, a thread with the turn checks `is_stopped`: `stop` notifies the poller once, and it may reach any of them.
  Nothing here starts a thread.
- **The reactor has no timers** (`docs/QA.md`, R96). A `Parker` drives those of its thread (`timer::local`), with or without the turn: whatever
  waits in it waits no longer than until the first, and calls `local::process` after.
- Lock order: the table of sources, then the state of a source. Wakers are woken, and dropped, under neither; the turn is still held then, as in smol.
- `readiness.rs` is the runtime interface's readiness on top of a source; it adds the "ready until cleared" flag and nothing else.
- **`reactor.rs`, `source.rs`, `driver.rs`, `readiness.rs` and `slab.rs` are compiled by the loom models too** (`docs/QA.md`, R117), over a poller of the models' own. They take
  their locks, atomics, `thread`, `thread_local!` and `Instant` from `sync.rs`, never from std, and name nothing of `mio`, `libc` or the system. What they use of `poller.rs`,
  `sys.rs`, `signals.rs` and `timer` has a stand-in in `loom-models/io/src/`: a new call there needs one. After a change to them: `just loom`.

## The module `timer` (`src/timer/`)

It was the crate `gk-snap-timer` until 0.4.0 (`docs/QA.md`, R116), and is kept apart from the rest: nothing in it names the reactor, and the reactor
names only `GlobalTimer` and `local`. Its tests are `tests/timer/`, its rows of parity W11 to W16 of `PARITY.md`.

- **What drives the timers, not the timers.** The wheel and its future are `adaptif-gatotkaca-timers` (`docs/QA.md`, R114), which has no thread, clock or way
  of waiting. Its repository is `~/rust-dev/adaptif-gatotkaca-timers`; a bug in the wheel is fixed there. Nothing of the reactor is used there; `mio`
  is, by `global.rs` alone.
- **No type of our own for a timer, a handle, a deadline or an error**: they are those of that crate, re-exported as `shared`, so that runtimes can put their timers into each other's
  wheels. Ours are `TimerThread`, an engine, `GlobalTimer`, its name, and `TimerScope`, a choice: that crate has no engine. They implement its contracts (user, 2026-12-31):
  `GlobalTimer` is a `TimerGlobal`, `LocalDriver` a `TimerLocal`. The wheel keeps one waker, so `GlobalTimer::poll_timers` gives it one that wakes the timer thread too; never forward it
  as it is. `tests/timer/contracts.rs` knows the traits alone.
- **The readme of that crate is the reference for how a wheel is driven** (user, 2026-12-31). `global.rs` is its "Engine 2", `local.rs` its "Engine 1", `watch.rs` its
  "Helping a late driver".
- **No lock here** (user, 2026-12-31): the wheel has the one that is needed. The timer thread owns its wheel and its list of the wheels it helps with; others send it theirs.
- **A local timer is made with `GlobalTimer::timer_in`, where it is polled, and `settle`d before each later poll and each reset.** Not made global and then moved: that
  changes counts which all threads share. Only the thread itself may set timers of its wheel: nobody else would tell it, or the timer thread.
- **Two scopes** (`docs/QA.md`, R96): a local timer is in the wheel of the thread that polls it, a global one in that of the timer thread.
  Only the thread itself puts timers into its local wheel, so that one needs no notification but that of the threads that look after it. Whoever makes a thread poll holds a
  `LocalDriver`, heeds `local::next_wake` when it waits, and calls `local::process` after its polls; before it blocks it calls `local::suspend`.
  If it does not come back from a poll, the `TimerThread` steps in (`watch.rs`; R110): so any thread may process a local wheel.
  In snap the `Parker` does so, and `src/executor.rs` after each task and in `block_in_place`.
- **No unsafe code**, though the crate around it allows it: `mod.rs` forbids it, and that line stays. Whoever has a timer boxes it, or pins it with `pin!`.
- A local wheel is given its waker once, by `poll_timers` when it is made; after that snap calls only `fire_due` on it, which leaves the waker in place. `LocalDriver::poll_timers` puts one there that does the same, and wakes the driver.
- `TimerPanics`, the wakers that panicked, is dropped: the panic hook has told of them, and all others were woken. Each place says so.
- `local.rs`: the wheel of a thread, and what `GlobalTimer::settle` does. `global.rs`: the timer thread. `watch.rs`: how that
  helps threads that are late.

## The module `task` (`src/task/`)

It was the crate `gatotkaca-snap-task` until the rename of 0.4.0 (`docs/QA.md`, R120). Its tests are `tests/task.rs`, ported from `async-task`'s on std alone.

- One allocation holds a future, its state and its output. Adapted from `async-task` 4.8.0 (`NOTICE`); the rows K1 to K10 of `PARITY.md`
  say what is the same and what differs.
- **Unsafe is allowed here**, with a `// SAFETY:` comment on every block. No dependency but `contracts`.
- **The state machine is compiled once**: `raw.rs` is not generic. Only the four functions of the vtable are compiled per
  future. Keep it so, it is what keeps users' builds short.
- The state word and its flags are documented in `raw.rs`. A change to a transition needs a test that reaches it,
  `just miri`, and `just loom`: a model in `loom-models/task/src/models/` for a new pair of operations that can race.
- **Shared state goes through `task/sync.rs`**: `Arc`, the atomics and `UnsafeCell` are named there, and never taken from std in another
  file. The models compile these files with loom's in their place (`docs/QA.md`, R117): `loom-models/task/src/task/sync.rs`. What
  `UnsafeCell::access` gives is held for as long as the value is used: in a model, two at a time are a failure.
- `task/api.rs`: `Schedule`, and the three ways to make a task. `task/raw.rs`: state, wakers, running, cancelling. `task/cell.rs`: the generic part.
  `task/handle.rs`: `JoinHandle`, `AbortHandle`. `task/local.rs`: futures that stay on one thread.
