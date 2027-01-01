# gatotkaca-snap-io

The reactor of [Gatotkaca Snap](https://github.com/csatrio/adaptif-gatotkaca-snap#readme): sockets and signals, watched by whichever
thread has nothing else to do, and what drives the timers.

Adapted from [`async-io`](https://github.com/smol-rs/async-io) 2.7.0 and [`async-net`](https://github.com/smol-rs/async-net) 2.0.0,
whose behaviour it keeps (see [NOTICE](NOTICE)). The differences: a `Reactor` is a value and not a static, and it can be stopped. The
OS is polled with `mio`.

- **The reactor**: `Reactor`, `Parker` (the wait of a thread that polls), `Readiness`, `Registration`, `Ready` and `Stopped`.
- **Sockets**: `Socket`, `Async`, and what binds, listens, opens and connects TCP, UDP and Unix sockets, with the options of
  `gatotkaca-snap-contracts`.
- **Buffers**: receive and read calls that fill memory which was never written.
- **Signals**: `SignalListener`.
- **The module `timer`**: the wheel of each thread, driven by its polls, and the timer thread that drives the rest. The wheel and its
  future are those of [`adaptif-gatotkaca-timers`](https://crates.io/crates/adaptif-gatotkaca-timers); this module only drives them.
  It forbids unsafe code itself.

No thread is started here. Linux is what it is made and tested for; Unix and Windows have code of their own.

An application uses `adaptif-gatotkaca-snap`, which builds on this crate.

## License

Licensed under either of

- Apache License, Version 2.0 ([LICENSE-APACHE](LICENSE-APACHE) or <https://www.apache.org/licenses/LICENSE-2.0>)
- MIT license ([LICENSE-MIT](LICENSE-MIT) or <https://opensource.org/licenses/MIT>)

at your option. Parts adapted from other projects are listed in [NOTICE](NOTICE).

Copyright © 2026 [PT Adaptif Sinergi Dinamis](https://adaptif.co.id/).
