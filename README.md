# Gatotkaca Snap

Gatotkaca Snap is optimized for the fastest compile time possible, with as little dependency as possible. This runtime is
geared towards desktop applications, and serves as a very fast development mock runtime for any Gatotkaca lineup product.
We strive for correctness and robustness while giving snappy fast compile times.

## Status

The runtime works and passes the behaviour tests of its interface on Linux and on Windows, and passed them on macOS at 0.1.0. On Linux it
also passes the acceptance test, the suite of `gatotkaca-web`, but for three tests that are left out there by name (docs/QA.md, R80). On
Windows (`x86_64-pc-windows-msvc`) the workspace's own tests run; the suites of `gatotkaca-web` do not. Since 0.1.0 macOS has been linted,
not tested. A light [tokio shim](#crates-that-need-tokio) lets `gatotkaca-web` and `reqwest` run on it.

## Use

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

A socket is used as in the standard library, with the runtime's handle first and the options last:

```rust
use adaptif_gatotkaca_snap::net::{SocketOptions, TcpListener, TcpStream};
use adaptif_gatotkaca_snap::{RuntimeConfig, SnapRuntime};

let runtime = SnapRuntime::new(&RuntimeConfig::default())?;
let handle = &runtime.handle();
let answer = runtime.block_on(async {
    let listener = TcpListener::bind(handle, "127.0.0.1:0", &SocketOptions::new())?;
    let client = TcpStream::connect(handle, listener.local_addr()?, &SocketOptions::new().tcp_nodelay(true)).await?;
    let (server, _address) = listener.accept().await?;
    client.write_all(b"ping").await?;
    let mut buf = [0; 16];
    let count = server.read(&mut buf).await?;
    std::io::Result::Ok(buf[..count].to_vec())
})?;
assert_eq!(answer, b"ping");
# Ok::<(), std::io::Error>(())
```

## Crates that need tokio

`tokio-shim/` is a package named `tokio`: the part of tokio 1.55's API that `gatotkaca-web`, `reqwest`, `salvo` and their dependencies use, on snap.
With it those crates run on snap, unchanged, and the real tokio is not in the build. It cannot be on crates.io, where that name is
tokio's, so an application takes it from this repository, in the `Cargo.toml` at the root of its workspace:

```toml
[dependencies]
adaptif-gatotkaca-snap = "0.1.1"
reqwest = { version = "0.13", features = ["json"] }

[patch.crates-io]
tokio = { git = "https://github.com/csatrio/adaptif-gatotkaca-snap", tag = "v<version of snap>" }
```

**The tag is that of the snap you use.** The shim runs on your snap, so `reqwest` finds your runtime. Up to `v0.1.1` it brought its own, and needed a
second line that patches `adaptif-gatotkaca-snap` to the same tag.

Then `reqwest` runs on a `SnapRuntime`:

```rust,ignore
use adaptif_gatotkaca_snap::{RuntimeConfig, SnapRuntime};

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let runtime = SnapRuntime::new(&RuntimeConfig::default())?;
    let body = runtime.block_on(async {
        let response = reqwest::get("https://example.com").await?;
        response.error_for_status()?.text().await
    })?;
    println!("{body}");
    Ok(())
}
```

`tokio-util` and `tokio-rustls` of crates.io run on it as they are. Those of
[adaptif-gatotkaca-tokio-shim](https://github.com/csatrio/adaptif-gatotkaca-tokio-shim) are the same code, and the second takes another TLS library than rustls, too: patch
them in from there. `salvo` 1.3.1 has been run on all three.

An application that names tokio itself keeps its `tokio = "1"`, and `tokio::runtime::Runtime` is then a runtime of snap's.

**Check that the patch is used.** Cargo only warns when it is not, and builds the real tokio instead:

```sh
cargo update tokio adaptif-gatotkaca-snap    # an existing Cargo.lock still names those of crates.io
cargo tree -i tokio                          # must show one version, which ends in +snap.3
```

If it still shows the real one, a crate asks for a feature of tokio that the shim lacks. It has `fs`, `io-util`, `macros`, `net`, `rt`,
`rt-multi-thread`, `sync` and `time`, and `full`, which is all of these.

What is missing is an error of the compiler, not a surprise at run time, but for the last two of these:

- The macros are all there, but `#[tokio::main]` and `#[tokio::test]` take only the options `flavor`, `worker_threads` and `crate`.
- There are no `process`, `signal`, `io::stdin` and the like, `sync::Barrier`, `LocalSet` or paused clock.
- Connecting a `TcpSocket` that was bound to an address first gives the error `Unsupported`.
- On Windows, opening a named pipe (`reqwest`'s `windows_named_pipe`) gives the error `Unsupported`.

`reqwest` compiles with every feature. It and `salvo` have been run on Linux; for Windows and macOS `reqwest` has only been compiled, and `salvo` has not.

## Design

- **Few dependencies.** The Rust standard library comes first.
- **smol's code, adapted onto the standard library.** [PARITY.md](PARITY.md) lists how smol works and what snap does. No smol crate is a
  dependency; [`mio`](https://crates.io/crates/mio) waits for the system's events.
- **Threads:** a pool for async tasks, where one thread serves any number of waiting tasks; a pool for blocking calls. A thread that waits
  polls for I/O and signals itself, as in smol, and one more steps in when all are busy.
- **Sockets like those of the standard library:** `net::{TcpStream, TcpListener, UdpSocket}`, and the Unix ones, have its methods with the same names, arguments,
  results and errors; what can wait is `async`. `bind` and `connect` take `SocketOptions`, with the options of TCP, UDP and Unix sockets that std cannot
  set. The documentation of the module `net` says what differs.
- **I/O into `BytesMut`:** `read_buf` and `recv_buf` have the system write into the buffer's free room, without zeroing it or copying. To send
  one, `freeze` it.
- **Timers on timer wheels:** timeouts and deadlines are driven by the thread that polls them, sleeps and intervals by a timer thread;
  `with_scope(TimerScope::Local)` or `Global` changes that.
- **One worker for each CPU by default.** `RuntimeConfig::worker_threads` sets another number. With one, a task that blocks its thread stops
  them all.
- **Runtime interface:** [`adaptif-gatotkaca-runtime`](https://crates.io/crates/adaptif-gatotkaca-runtime).
- **No TLS.** `SnapNet` has no TLS acceptor; an application puts a TLS library over a `TcpStream`.
- **Both thread pools:** [`adaptif-gatotkaca-threadpool`](https://crates.io/crates/adaptif-gatotkaca-threadpool).
- **No unsafe code**, except in the crates made for it, `task/`, `io/` and `timer/`.

## Workspace

| Crate | Folder | Holds |
|---|---|---|
| `adaptif-gatotkaca-snap` | `.` | the library |
| `adaptif-gatotkaca-snap-contracts` | `contracts/` | shared structs and traits, standard library only |
| `adaptif-gatotkaca-snap-task` | `task/` | the task, adapted from async-task |
| `gk-snap-timer` | `timer/` | the timers: a timer wheel for each thread, and one for all, adapted from tokio's |
| `tokio` (not on crates.io) | `tokio-shim/` | the part of tokio's API that `gatotkaca-web` and `reqwest` need, on snap: it implements `adaptif-gatotkaca-tokio-shim` |
| `adaptif-gatotkaca-snap-io` | `io/` | sockets and signals, adapted from async-io and async-net |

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
