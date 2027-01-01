# gatotkaca-snap-task

The task of [Gatotkaca Snap](https://github.com/csatrio/adaptif-gatotkaca-snap#readme), for building an executor.

A task is a future with its state and its output in one allocation. Creating one gives a `Runnable`, which polls the future once,
and a `JoinHandle`, which awaits the output. When the future is woken, a new `Runnable` is handed to the task's `Schedule`.

- `Schedule`: how a task reaches the executor that runs it.
- `spawn`, `spawn_here` and `spawn_local`: the three ways to make a task, the last one for a future that stays on its thread.
- `JoinHandle` and `AbortHandle`: awaiting a task's output, detaching it or cancelling it.
- `JoinError`: the output when a task panicked or was cancelled.

Adapted from [`async-task`](https://github.com/smol-rs/async-task) 4.8.0, whose behaviour it keeps (see [NOTICE](NOTICE)). The main
differences: dropping the join handle lets the task run on, errors come back as a `JoinError`, and the state machine is compiled once
instead of once per future. It holds unsafe code, with `// SAFETY:` on every block; its only dependency is `gatotkaca-snap-contracts`.

An application uses `adaptif-gatotkaca-snap`, which builds on this crate.

## License

Licensed under either of

- Apache License, Version 2.0 ([LICENSE-APACHE](LICENSE-APACHE) or <https://www.apache.org/licenses/LICENSE-2.0>)
- MIT license ([LICENSE-MIT](LICENSE-MIT) or <https://opensource.org/licenses/MIT>)

at your option. Parts adapted from other projects are listed in [NOTICE](NOTICE).

Copyright © 2026 [PT Adaptif Sinergi Dinamis](https://adaptif.co.id/).
