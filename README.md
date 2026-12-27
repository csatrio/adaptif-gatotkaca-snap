# Gatotkaca Snap

Gatotkaca Snap is optimized for the fastest compile time possible, with as little dependency as possible. This runtime is
geared towards desktop applications, and serves as a very fast development mock runtime for any Gatotkaca lineup product.
We strive for correctness and robustness while giving snappy fast compile times.

## Status

The runtime works and passes the behaviour tests of its interface on Linux and on Windows, and passed them on macOS at 0.1.0. On Linux it
also passes the acceptance test, the suite of `gatotkaca-web`, but for three tests that are left out there by name (docs/QA.md, R80). On
Windows (`x86_64-pc-windows-msvc`) the workspace's own tests run; the suites of `gatotkaca-web` do not. Since 0.1.0 macOS has been linted,
not tested. A light tokio shim lets `gatotkaca-web` and `reqwest` run on it.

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
- **Threads:** a pool for async tasks, where one thread serves any number of waiting tasks; a pool for blocking calls. A thread that waits
  polls for I/O, timers and signals itself, as in smol, and one more steps in when all are busy.
- **One worker for each CPU by default.** `RuntimeConfig::worker_threads` sets another number. With one, a task that blocks its thread stops
  them all.
- **Runtime interface:** [`adaptif-gatotkaca-runtime`](https://crates.io/crates/adaptif-gatotkaca-runtime).
- **No TLS.** `SnapNet` has no TLS acceptor; an application puts a TLS library over a `TcpStream`.
- **Both thread pools:** [`adaptif-gatotkaca-threadpool`](https://crates.io/crates/adaptif-gatotkaca-threadpool).
- **No unsafe code**, except in the crates made for it, `task/` and `io/`, and in the files of tokio in `tokio-shim/`.

## Workspace

| Crate | Folder | Holds |
|---|---|---|
| `adaptif-gatotkaca-snap` | `.` | the library |
| `adaptif-gatotkaca-snap-contracts` | `contracts/` | shared structs and traits, standard library only |
| `adaptif-gatotkaca-snap-task` | `task/` | the task, adapted from async-task |
| `tokio` (not published) | `tokio-shim/` | the part of tokio's API that `gatotkaca-web` and `reqwest` need, on snap |
| `adaptif-gatotkaca-snap-io` | `io/` | sockets, timers and signals, adapted from async-io and async-net |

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
