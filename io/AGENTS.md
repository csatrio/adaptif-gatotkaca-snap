# io

Scope: `adaptif-gatotkaca-snap-io`. The root `AGENTS.md` applies as well.

- **Networking follows smol to the letter** (rule 12). `reactor.rs` and `source.rs` are adapted from async-io 2.7.0, `socket.rs` and
  `connect.rs` from it and from async-net 2.0.0 (`NOTICE`). The rows R1 to R13 and N1 to N14 of `PARITY.md` say what is the same. Read the
  original beside a change: `~/rust-dev/smol/async-io/src/reactor.rs`.
- **`mio` is used in `poller.rs` and `sys.rs` alone** (`docs/QA.md`, R92). It is edge-triggered, and the rest relies on smol's one-shot
  semantics: every wait that begins has to call `Poller::arm`, which registers the source again and so asks for the state of the moment.
  Never leave that out because the source "is registered already": what was ready before is then not reported.
- **Unsafe is allowed here**, with a `// SAFETY:` comment on every block. Keep it out of `reactor.rs`: the calls that need it are in
  `buf.rs`, `poller.rs`, `source.rs`, `socket.rs`, `connect.rs`, `options.rs`, `signals.rs` and `sys.rs`.
- **`options.rs` sets the options of `contracts::socket`.** The numbers are `libc`'s and `windows-sys`'s. An option gets a line in each `match`, and a case in
  `tests/reactor/options.rs`, which reads it back. Those that need a right are only read back as root of a namespace:
  `unshare -rn sh -c 'ip link set lo up; cargo test --offline -p adaptif-gatotkaca-snap-io --test reactor options'`. `connect.rs` takes the steps of std's
  `bind` with the options in between; without an option it calls std's.
- **`buf.rs` receives into memory that was never written** (`docs/QA.md`, R98). A buffer's length grows by the count that the system returned,
  and by nothing else. A `BufMut` is foreign code: call it under no lock. A `Vec` without room makes some as a `BufMut`, where the interface
  wants none: the library's `with_spare` sees to that.
- Whoever holds the `Turn` polls: a thread that waits in a `Parker`, or the one in `Reactor::run` when nobody else does (`driver.rs`, from
  async-io's). Before it waits, a thread with the turn checks `is_stopped`: `stop` notifies the poller once, and it may reach any of them.
  Nothing here starts a thread but `GlobalTimer`.
- **`src/timers/` drives timers, and has none** (`docs/QA.md`, R96, R113). Every timer, handle, deadline and error is a type of `adaptif-gatotkaca-timers`, so that runtimes can put
  their timers into each other's wheels: add no type of our own for one of these. A bug in the wheel is fixed in that repository (`~/rust-dev/adaptif-gatotkaca-timers`).
  - `global.rs`: the timer thread, which waits in a `Poller`. `local.rs`: the wheel of a thread. `watch.rs`: how the timer thread helps threads that are late (R110), so any
    thread may fire a local wheel. No unsafe code: `lib.rs` forbids it for the module.
  - A `Parker` drives the timers of its thread, with or without the turn: whatever waits in it waits no longer than until the first, and calls `local::process` after. The library
    does so after each task, and calls `local::suspend` before it blocks in place.
  - **A local timer is `settle`d before each poll and each reset.** Only the thread itself may set timers of its wheel: nobody else would tell it, or the timer thread.
  - A local wheel gets its waker once, by `poll_timers` when it is made; after that only `fire_due` is called on it, which leaves the waker in place.
  - `TimerPanics`, the wakers that panicked, is dropped: the panic hook has told of them, and all others were woken. Each place says so.
- Lock order: the table of sources, then the state of a source. Wakers are woken, and dropped, under neither; the turn is still held then, as in smol.
- `readiness.rs` is the runtime interface's readiness on top of a source; it adds the "ready until cleared" flag and nothing else.
