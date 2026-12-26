# Gatotkaca Snap

Gatotkaca Snap is optimized for the fastest compile time possible, with as little dependency as possible. This runtime is
geared towards desktop applications, and serves as a very fast development mock runtime for any Gatotkaca lineup product.
We strive for correctness and robustness while giving snappy fast compile times.

## Status

The runtime works and passes the behaviour tests of its interface on macOS. On Windows and Linux it is compiled, not yet run. A light
tokio shim lets `gatotkaca-web`, the acceptance test, run on it.

```sh
cargo add adaptif-gatotkaca-snap adaptif-gatotkaca-runtime
```

```rust
use adaptif_gatotkaca_runtime::timers::GatotkacaTimer;
use adaptif_gatotkaca_snap::{RuntimeConfig, SnapRuntime};
use std::time::Duration;

let runtime = SnapRuntime::new(&RuntimeConfig::default())?;
let handle = runtime.handle();
let task = handle.spawn({
    let timer = handle.clone();
    async move {
        timer.sleep(Duration::from_millis(1)).await;
        42
    }
});
assert_eq!(runtime.block_on(task)?, 42);
# Ok::<(), Box<dyn std::error::Error>>(())
```

## Design

- **Few dependencies.** The Rust standard library comes first.
- **smol's code, adapted onto the standard library.** [PARITY.md](PARITY.md) lists how smol works and what snap does. The only smol crate
  is `polling`.
- **Threads:** worker threads for async tasks, where one thread serves any number of waiting tasks and steals from the others when it has
  none; a pool for blocking calls. Each worker has a reactor of its own, sockets, timers and all, and sleeps in its poller: an event
  wakes the one thread that runs its task, and an idle runtime wakes nobody.
- **One worker for each CPU by default.** `RuntimeConfig::worker_threads` sets another number. With one, a task that blocks its thread stops
  them all.
- **Runtime interface:** [`adaptif-gatotkaca-runtime`](https://crates.io/crates/adaptif-gatotkaca-runtime).
- **Scheduler and blocking pool:** both are built on `pool/`, a copy of the lock-free queues and the wake protocol of
  [`adaptif-gatotkaca-threadpool`](https://crates.io/crates/adaptif-gatotkaca-threadpool). Each worker has a ring that the others steal
  from; blocking calls run on its pool, with the task itself as the job.
- **No unsafe code**, except in the crates made for it, `task/`, `io/` and `pool/`, and in the files of tokio in `tokio-shim/`.

## Workspace

| Crate | Folder | Holds |
|---|---|---|
| `adaptif-gatotkaca-snap` | `.` | the library |
| `adaptif-gatotkaca-snap-contracts` | `contracts/` | shared structs and traits, standard library only |
| `adaptif-gatotkaca-snap-task` | `task/` | the task, adapted from async-task |
| `tokio` (not published) | `tokio-shim/` | the part of tokio's API that `gatotkaca-web` needs, on snap |
| `adaptif-gatotkaca-snap-io` | `io/` | sockets, timers and signals, adapted from async-io and async-net |
| `adaptif-gatotkaca-snap-pool` | `pool/` | lock-free queues, the sleepers of the scheduler and the blocking pool, copied from adaptif-gatotkaca-threadpool |

## Development

Needs Rust (the version in `rust-toolchain.toml`), `just`, `shellcheck` and `shfmt`.

```sh
just verify   # format check, lints, dependency rule, tests
```

Rules for working in this repository: [AGENTS.md](AGENTS.md).

## Credits

Snap's runtime is inspired by the [smol](https://github.com/smol-rs) runtime, and smol's components are used here with
great joy and admiration. Thank you to the smol team: <https://github.com/smol-rs>.

## License

Licensed under either of

- Apache License, Version 2.0 ([LICENSE-APACHE](LICENSE-APACHE) or <https://www.apache.org/licenses/LICENSE-2.0>)
- MIT license ([LICENSE-MIT](LICENSE-MIT) or <https://opensource.org/licenses/MIT>)

at your option.

Unless you explicitly state otherwise, any contribution intentionally submitted
for inclusion in this work by you, as defined in the Apache-2.0 license, shall
be dual licensed as above, without any additional terms or conditions.

Copyright © 2026 [PT Adaptif Sinergi Dinamis](https://adaptif.co.id/).
