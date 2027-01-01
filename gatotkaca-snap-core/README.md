# gatotkaca-snap-core

The core of [Gatotkaca Snap](https://github.com/csatrio/adaptif-gatotkaca-snap#readme): the reactor that watches sockets and signals,
what drives the timers, and the task.

The reactor is adapted from [`async-io`](https://github.com/smol-rs/async-io) 2.7.0 and
[`async-net`](https://github.com/smol-rs/async-net) 2.0.0, and the task from
[`async-task`](https://github.com/smol-rs/async-task) 4.8.0, whose behaviour they keep (see [NOTICE](NOTICE)). The differences: a
`Reactor` is a value and not a static, and it can be stopped; dropping a `JoinHandle` lets its task run on. The OS is polled with
`mio`.

- **The reactor**: `Reactor`, `Parker` (the wait of a thread that polls), `Readiness`, `Registration`, `Ready` and `Stopped`.
- **Sockets**: `Socket`, `Async`, and what binds, listens, opens and connects TCP, UDP and Unix sockets, with the options of
  `gatotkaca-snap-contracts`.
- **Buffers**: receive and read calls that fill memory which was never written.
- **Signals**: `SignalListener`.
- **The module `timer`**: the wheel of each thread, driven by its polls, and the timer thread that drives the rest. The wheel and its
  future are those of [`adaptif-gatotkaca-timers`](https://crates.io/crates/adaptif-gatotkaca-timers); this module only drives them.
  It forbids unsafe code itself.
- **The module `task`**: for building an executor. `spawn`, `spawn_here` and `spawn_local` make a task; a `Schedule` receives its
  `Runnable` (one poll) whenever it is woken; `JoinHandle` and `AbortHandle` await, detach or cancel it; errors come back as a
  `JoinError`. The task holds unsafe code, with `// SAFETY:` on every block.

The reactor starts no thread. Linux is what it is made and tested for; Unix and Windows have code of their own.

An application uses `adaptif-gatotkaca-snap`, which builds on this crate.

## License

Licensed under either of

- Apache License, Version 2.0 ([LICENSE-APACHE](LICENSE-APACHE) or <https://www.apache.org/licenses/LICENSE-2.0>)
- MIT license ([LICENSE-MIT](LICENSE-MIT) or <https://opensource.org/licenses/MIT>)

at your option. Parts adapted from other projects are listed in [NOTICE](NOTICE).

Copyright © 2026 [PT Adaptif Sinergi Dinamis](https://adaptif.co.id/).
