# Gatotkaca Snap

An async runtime for Rust that compiles fast and has few dependencies: 13 crates on Linux, its own included. It is made for desktop
applications, and as a quick development runtime for the Gatotkaca products.

- **Tasks** on a pool of threads or on one thread, blocking calls, local tasks, cancellation tokens, a graceful shutdown.
- **Sockets shaped like those of the standard library**: TCP, UDP and Unix, `async` where they can wait, with some fifty socket options.
- **Timers, files, signals**, and readiness of any other descriptor.
- **A package `tokio`** that runs on it. With one line in `Cargo.toml`, crates written for tokio, such as `reqwest` and `salvo`, run on snap.

**Contents:** [Status](#status) · [Install](#install) · [Quick start](#quick-start) · [The runtime](#the-runtime) · [Tasks](#tasks) ·
[Time](#time) · [Sockets](#sockets) · [Files](#files) · [Signals](#signals) · [Other descriptors](#other-descriptors) · [Errors](#errors) ·
[Code for any runtime](#code-for-any-runtime) · [Crates that need tokio](#crates-that-need-tokio) · [Upgrading from 0.2](#upgrading-from-02) · [Upgrading from 0.1](#upgrading-from-01) ·
[Design](#design) · [Workspace](#workspace) · [Development](#development)

## Status

**Linux is what snap is made and tested for.** There it passes its own tests, those of `gatotkaca-web`, and with the `tokio` package those of `reqwest`, `salvo` and tokio itself.

Windows, macOS and FreeBSD are a bonus: there is code for them, and nobody promises that it works. 0.1.1 passed its own tests on Windows, and 0.1.0 on macOS; 0.2.0 to 0.4.0 have
not been run on either.

Three tests of `gatotkaca-web` are left out by name, for reasons that are not snap's (`docs/QA.md`, R80). Rust 1.89 or later is needed.

## Install

```toml
[dependencies]
adaptif-gatotkaca-snap = "0.4"
adaptif-gatotkaca-runtime = "0.7"
```

The second crate holds the traits of the [runtime interface](#code-for-any-runtime). Timers, files, signals and task-local values are
called through them, so an application that uses those imports the traits. Tasks and sockets need only the first crate. Neither has features to choose.

To use the `tokio` package too, see [Crates that need tokio](#crates-that-need-tokio).

## Quick start

```rust
use adaptif_gatotkaca_runtime::timers::GatotkacaTimer;
use adaptif_gatotkaca_snap::{RuntimeConfig, SnapRuntime};
use std::time::Duration;

fn main() -> Result<(), Box<dyn std::error::Error>> {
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
    Ok(())
}
```

A TCP server that answers with what it gets:

```rust,no_run
use adaptif_gatotkaca_snap::net::{SocketOptions, TcpListener, TcpStream};
use adaptif_gatotkaca_snap::{RuntimeConfig, SnapRuntime};
use std::io;

async fn echo(stream: TcpStream) -> io::Result<()> {
    let mut buf = [0; 4096];
    loop {
        let count = stream.read(&mut buf).await?;
        if count == 0 {
            return Ok(());
        }
        stream.write_all(&buf[..count]).await?;
    }
}

fn main() -> io::Result<()> {
    let runtime = SnapRuntime::new(&RuntimeConfig::default())?;
    let handle = runtime.handle();
    runtime.block_on(async {
        let listener = TcpListener::bind(&handle, "127.0.0.1:7000", &SocketOptions::new())?;
        loop {
            let (stream, _address) = listener.accept().await?;
            handle.spawn(echo(stream));
        }
    })
}
```

## The runtime

`SnapRuntime` owns the threads. `SnapHandle`, from `runtime.handle()`, is what the rest of a program works with: it is cheap to clone, and works from any thread.

| | Tasks run on |
|---|---|
| `SnapRuntime::new(&config)` | a pool of threads, started with the first task |
| `SnapRuntime::current_thread(&config)` | the thread that is in `block_on`, and only during it |

`RuntimeConfig` has two settings. `None` leaves the choice to snap:

| Field | What it sets | By default |
|---|---|---|
| `worker_threads` | the threads that run tasks. A current-thread runtime has one, and does not use this | one for each CPU |
| `max_blocking_threads` | how many threads `spawn_blocking` and the file calls may have at most. They are started when they are needed | 512 |

```rust
use adaptif_gatotkaca_snap::{RuntimeConfig, SnapRuntime};
use std::num::NonZeroUsize;

fn main() -> std::io::Result<()> {
    let config = RuntimeConfig { worker_threads: NonZeroUsize::new(2), ..RuntimeConfig::default() };
    let runtime = SnapRuntime::new(&config)?;
    assert_eq!(runtime.handle().worker_count(), 2);
    Ok(())
}
```

With one worker, a task that blocks its thread stops all the others, and their I/O.

**`block_on`** runs a future on the calling thread until it is done. It panics on a worker, which it would block; in a task use `.await`, or
[`block_in_place`](#blocking-work).

**The current runtime.** Inside a task and in `block_on`, `SnapHandle::try_current()` gives the handle. On any other thread `handle.enter()` makes a
runtime the current one for as long as the guard lives.

### Shutdown

| | New work | Tasks that still run |
|---|---|---|
| `runtime.shutdown(Some(limit))` | refused | get up to `limit` to end, then are cancelled |
| `runtime.shutdown(None)` | refused | get as long as they need |
| `runtime.stop_and_wait(limit)` | refused | are cancelled at once; waits until no code of theirs runs any more |
| dropping the runtime | refused | are cancelled at once, without waiting |

`shutdown` tells tasks to stop by a token. It returns `Clean`, `TimedOut` or `AlreadyShutDown`:

```rust
use adaptif_gatotkaca_runtime::runtime::ShutdownResult;
use adaptif_gatotkaca_snap::{RuntimeConfig, SnapRuntime};
use std::time::Duration;

fn main() -> std::io::Result<()> {
    let runtime = SnapRuntime::new(&RuntimeConfig::default())?;
    let handle = runtime.handle();
    let stop = handle.shutdown_token();
    handle.spawn(async move {
        stop.cancelled().await;
        // Finish what was begun.
    });
    assert_eq!(runtime.shutdown(Some(Duration::from_secs(5))), ShutdownResult::Clean);
    assert!(handle.is_shutdown());
    Ok(())
}
```

A blocking call that has begun cannot be stopped. One that must run even if the shutdown comes first is started with `spawn_blocking_mandatory`.

## Tasks

| Call on `SnapHandle` | Runs |
|---|---|
| `spawn(future)` | a task on any worker. The future is `Send` |
| `spawn_local(move \|\| future)` | a task that stays on one worker's thread. The closure is `Send`, the future it makes need not be |
| `spawn_local_on(index, move \|\| future)` | the same, on the worker you name |
| `spawn_here(future)` | a future that is not `Send`, on a current-thread runtime |
| `spawn_blocking(closure)` | a closure that may block, on the blocking pool |
| `spawn_blocking_mandatory(closure)` | the same, also if the runtime is shut down while it is queued |
| `block_in_place(closure)` | a closure that may block, on this thread. Another one takes over the tasks meanwhile |

A task starts at once, and does not wait for its `JoinHandle` to be polled. Dropping the handle lets the task run on. Awaiting it gives the output or a `JoinError`:

```rust
use adaptif_gatotkaca_snap::{RuntimeConfig, SnapRuntime};
use std::future::pending;

fn main() -> std::io::Result<()> {
    let runtime = SnapRuntime::new(&RuntimeConfig::default())?;
    let handle = runtime.handle();
    runtime.block_on(async {
        // A task that is cancelled.
        let task = handle.spawn(pending::<()>());
        task.abort_handle().abort();
        assert!(task.await.unwrap_err().is_cancelled());

        // One that panics does so alone, and the payload is there for whoever awaits it.
        let task = handle.spawn(async { panic!("oh no") });
        let error = task.await.unwrap_err();
        assert!(error.is_panic());
        assert_eq!(*error.try_into_panic().unwrap().downcast::<&str>().unwrap(), "oh no");
    });
    Ok(())
}
```

If the system refuses the thread that a task needs, the task is cancelled, and `JoinError::refusal()` has the system's error.

### Blocking work

What computes for long or blocks holds up the other tasks of its thread. Move it away:

```rust
use adaptif_gatotkaca_snap::{JoinError, SnapHandle};

async fn hash(handle: &SnapHandle, data: Vec<u8>) -> Result<u64, JoinError> {
    // On a thread of the blocking pool.
    handle.spawn_blocking(move || data.iter().map(|byte| u64::from(*byte)).sum()).await
}

async fn borrow(handle: &SnapHandle, data: &[u8]) -> u64 {
    // On this thread, so it may borrow.
    handle.block_in_place(|| data.iter().map(|byte| u64::from(*byte)).sum())
}
```

A task that another one spawns or wakes may wait for the end of that one's poll before it starts. So never block in a poll until another task has
done something: await it, or use `block_in_place`.

**If the system refuses new threads**, `block_in_place` still works. The blocking pool always keeps one thread alive. While every worker is blocked and cannot be replaced, that
thread runs the waiting tasks:

- It runs at most 61 tasks at a time. Then the blocking calls have their turn, since they may have no other thread.
- It stops as soon as a worker is free again.
- One case it cannot help: a task that runs there and itself blocks in place, waiting for a blocking call. Await the blocking call instead.

This is for a system at its limit of threads. It does not apply to the limit that you set: once `max_blocking_threads` is reached, a worker that blocks in place is not replaced, and blocks its place, as in tokio.

**This can deadlock.** Do not have many tasks each call `block_in_place` and in it `block_on` a task that they have just spawned. With enough of them, every thread waits for a task that
no thread is left to run, and they hang for good. A low limit makes this easy to reach, and the default of 512 does not rule it out: 600 such tasks at once hang too. Await the new task instead.

In a server this stops everything, not only the requests over the limit. With the default settings on 12 CPUs, handlers that blocked like this on a task that took 100 ms answered 500 simultaneous requests, and none of 600.
With `.await` all of 5000 were answered. A load test can miss it: when the task had nothing to wait for, 5000 were answered either way. Idle connections do not count, only the handlers that block at the same moment.

### Taking turns

A poll may do 128 operations on snap's sockets and timers. Then the task has to let others run. A loop that does other work can take part, through the interface's
`GatotkacaRuntimeHandle`: `handle.consume_budget().await` counts one operation, `handle.yield_now().await` steps back at once, and
`handle.unconstrained(future)` runs a future without that limit. The module `budget` has the same for code that polls.

### Cancellation

A `CancellationToken` tells any number of tasks to stop. A child is cancelled with its parent, but not the other way round.

```rust
use adaptif_gatotkaca_snap::{CancellationToken, RuntimeConfig, SnapRuntime};

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let runtime = SnapRuntime::new(&RuntimeConfig::default())?;
    let server = CancellationToken::new();
    let request = server.child_token();
    let task = runtime.handle().spawn(async move { request.cancelled().await });
    server.cancel();
    runtime.block_on(task)?;
    Ok(())
}
```

### Task-local values

```rust
use adaptif_gatotkaca_runtime::task_local::GatotkacaTaskLocal;
use adaptif_gatotkaca_snap::{RuntimeConfig, SnapRuntime, task_local};

task_local! {
    static REQUEST: u32;
}

fn main() -> std::io::Result<()> {
    let runtime = SnapRuntime::new(&RuntimeConfig::default())?;
    let seen = runtime.block_on(REQUEST.scope(7, async { REQUEST.with(|id| *id) }));
    assert_eq!(seen, 7);
    // Outside of the scope there is none.
    assert_eq!(REQUEST.try_with(|id| *id), None);
    Ok(())
}
```

A spawned task does not inherit the value: give it a `scope` of its own.

## Time

A handle is also the timer, by the trait `GatotkacaTimer`:

| Call | Gives |
|---|---|
| `sleep(duration)`, `sleep_until(instant)` | a future that completes then. `reset` moves it |
| `timeout(duration, future)` | the output, or `Err(Elapsed)`. The future is dropped with the timeout |
| `interval(period)` | ticks, the first at once. Ticks that were missed are skipped, and the schedule stays |
| `deadline()` | one timer that is armed and disarmed many times, for the requests of a connection |
| `run_after(delay, closure)`, `run_every(period, closure)` | a `TimerTask`. Dropping it cancels the callback; `detach` lets it run on |

```rust
use adaptif_gatotkaca_runtime::timers::{GatotkacaInterval, GatotkacaTimer};
use adaptif_gatotkaca_snap::{RuntimeConfig, SnapRuntime};
use std::future::pending;
use std::time::Duration;

fn main() -> std::io::Result<()> {
    let runtime = SnapRuntime::new(&RuntimeConfig::default())?;
    let handle = runtime.handle();
    runtime.block_on(async {
        let late = handle.timeout(Duration::from_millis(5), pending::<()>()).await;
        assert!(late.is_err());

        let mut ticks = handle.interval(Duration::from_millis(2));
        for _ in 0..3 {
            ticks.tick().await;
        }
    });
    Ok(())
}
```

A timer is never early. On Linux and Windows it can be up to about 2 ms late.

Two arguments make an interval panic: a period of zero, given to `interval`, and `Duration::MAX`, given to its `reset_after`.

**Who drives a timer** can be chosen with `with_scope`:

| `timers::TimerScope` | Driven by | The default of |
|---|---|---|
| `Local` | the thread that polls it. If a task computes or blocks there, the timer thread steps in, and the timer is some milliseconds late | `timeout`, `deadline`, and the time limits of sockets |
| `Global` | a timer thread of the runtime, whatever the other threads do | `sleep`, `interval`, `run_after`, `run_every` |

A timeout that does not fire costs no system call. Local ones scale with the threads, as each has a wheel of its own: with 64 tasks setting timeouts on twelve threads,
one took 38 ns, against 519 on tokio 1.55; from a single task it was 141 against 121 (Linux, 2026-12-31).

**Timers of other runtimes.** The timers are those of [`adaptif-gatotkaca-timers`](https://crates.io/crates/adaptif-gatotkaca-timers), re-exported as `timers::shared`. Runtimes that use
that crate can put timers into each other's wheels:

| Call | Does |
|---|---|
| `handle.timer_wheel()` | gives the `TimerHandle` of this runtime's timer thread. Another runtime makes a timer for it, or moves one there with `move_to` |
| `with_wheel(handle)` on a sleep, timeout, interval or deadline | has it wait in the wheel of another runtime, given by its `TimerHandle` |

```rust
use adaptif_gatotkaca_runtime::timers::GatotkacaTimer;
use adaptif_gatotkaca_snap::timers::shared::contracts::{Deadline, Timers};
use adaptif_gatotkaca_snap::{RuntimeConfig, SnapRuntime};
use std::pin::pin;
use std::time::Duration;

fn main() -> std::io::Result<()> {
    let (one, other) = (SnapRuntime::new(&RuntimeConfig::default())?, SnapRuntime::new(&RuntimeConfig::default())?);
    let theirs = other.handle().timer_wheel().clone();
    one.block_on(async {
        // A timer of the shared type: any executor can wait for it.
        pin!(theirs.timer(Deadline::after(Duration::from_millis(5)))).await?;
        // One of snap's, in that wheel.
        one.handle().sleep(Duration::from_millis(5)).with_wheel(theirs).await;
        Ok(())
    })
}
```

Only make timers for the wheel of another runtime, and do not call `poll_timers` on its handle: a wheel wakes one driver, the last that called it, and that has to stay the thread of its
runtime. A wheel is only as punctual as whoever drives it. Once its runtime has shut down, a timer in it gives `TimerError::Stopped`, and a sleep of snap's panics, as after the shutdown of its own.

## Sockets

The module `net` has `TcpListener`, `TcpStream`, `UdpSocket`, and on unix `UnixListener`, `UnixStream` and `UnixDatagram`. They have the methods of the standard library's sockets,
with the same names, arguments, results and errors. What can wait is `async`. What makes a socket takes the runtime's handle first, and `bind` and
`connect` take the options last.

```rust
use adaptif_gatotkaca_snap::net::{SocketOptions, TcpListener, TcpStream, UdpSocket};
use adaptif_gatotkaca_snap::{RuntimeConfig, SnapRuntime};
use std::net::Shutdown;

fn main() -> std::io::Result<()> {
    let runtime = SnapRuntime::new(&RuntimeConfig::default())?;
    let handle = &runtime.handle();
    runtime.block_on(async {
        let listener = TcpListener::bind(handle, "127.0.0.1:0", &SocketOptions::new())?;
        let client = TcpStream::connect(handle, listener.local_addr()?, &SocketOptions::new().tcp_nodelay(true)).await?;
        let (server, _address) = listener.accept().await?;
        client.write_all(b"hello").await?;
        client.shutdown(Shutdown::Write)?;
        let mut got = Vec::new();
        server.read_to_end(&mut got).await?;
        assert_eq!(got, b"hello");

        let one = UdpSocket::bind(handle, "127.0.0.1:0", &SocketOptions::new())?;
        let other = UdpSocket::bind(handle, "127.0.0.1:0", &SocketOptions::new())?;
        one.send_to(b"ping", other.local_addr()?).await?;
        let mut buf = [0; 16];
        let (count, from) = other.recv_from(&mut buf).await?;
        assert_eq!((&buf[..count], from), (&b"ping"[..], one.local_addr()?));
        Ok(())
    })
}
```

| Socket | Made by |
|---|---|
| `TcpListener` | `bind` |
| `TcpStream` | `connect`, `connect_timeout`, `accept` of a listener |
| `UdpSocket` | `bind` |
| `UnixListener` | `bind` (a path), `bind_addr` (also an abstract name) |
| `UnixStream` | `connect`, `connect_addr`, `pair`, `accept` of a listener |
| `UnixDatagram` | `bind`, `bind_addr`, `unbound`, `pair` |
| each of them | `from_std`; and `into_std` gives the socket of the standard library back |

### What to know

- **`write` takes what there is room for**, and returns how much that was. `write_all` sends everything.
- **Names are looked up on the calling thread**, as in the standard library, and that blocks it. For a name such as `example.com` first call `resolve` of
  [`SnapNet`](#code-for-any-runtime), which uses the blocking pool, and connect to the addresses.
- **Dropping a future is safe** for a single operation: it has done nothing then. `read_exact`, `read_to_end` and `write_all` repeat an operation, so a part may be done.
- **Two tasks can use one socket.** `clone()` gives another handle of it, for no system call. Every `async` call takes `&self`, so a reference or an `Arc` works as well.
  `try_clone` duplicates the descriptor.
- **There is no TLS** in it. Put a TLS library over a `TcpStream`, or use `tokio-rustls` with the [`tokio` package](#crates-that-need-tokio).

### Time limits

`set_read_timeout` and `set_write_timeout` limit each call from its start. The call then ends with the error kind `WouldBlock`, on Windows too. The options `recv_timeout`
and `send_timeout` do the same from the beginning, also for `accept` and `connect`. After `set_nonblocking(true)` a call that would have to wait fails
with `WouldBlock` at once.

### Buffers that need not be zeroed

`read_buf` of a stream and `recv_buf` and `recv_buf_from` of a datagram socket let the system write into the free room of a `BytesMut`, or any other `BufMut`. Nothing is
zeroed first or copied afterwards. `reserve` decides how much is read at most.

```rust
use adaptif_gatotkaca_runtime::bytes::{Bytes, BytesMut};
use adaptif_gatotkaca_snap::net::TcpStream;

/// All that comes until the peer ends the stream.
async fn receive(stream: &TcpStream) -> std::io::Result<Bytes> {
    let mut buf = BytesMut::new();
    loop {
        buf.reserve(16 * 1024);
        if stream.read_buf(&mut buf).await? == 0 {
            return Ok(buf.freeze());
        }
    }
}
```

### Socket options

`SocketOptions` is a list of options. `bind` and `connect` set them before the socket is bound or connected, which some need, `reuse_port` for one:

```rust
use adaptif_gatotkaca_snap::SnapHandle;
use adaptif_gatotkaca_snap::net::{SocketOptions, TcpListener};
use std::time::Duration;

fn listen(handle: &SnapHandle) -> std::io::Result<TcpListener> {
    let options = SocketOptions::new()
        .reuse_address(true)
        .recv_buffer_size(256 * 1024)
        .keepalive(true)
        .tcp_keepalive_time(Duration::from_secs(60));
    TcpListener::bind(handle, "127.0.0.1:0", &options)
}
```

| For | Options |
|---|---|
| Every socket | `reuse_address`, `reuse_port`, `recv_buffer_size`, `send_buffer_size`, `recv_timeout`, `send_timeout`, `linger`, `out_of_band_inline`, `priority`, `mark`, `bind_device`, `cpu_affinity`, `busy_poll` |
| IPv4 and IPv6 | `ttl_v4`, `unicast_hops_v6`, `min_ttl_v4`, `min_hopcount_v6`, `tos_v4`, `tclass_v6`, `only_v6`, `freebind_v4`, `freebind_v6`, `ip_transparent_v4`, `ip_transparent_v6`, `recv_tos_v4`, `recv_tclass_v6`, `recv_hoplimit_v6` |
| TCP | `tcp_nodelay`, `tcp_cork`, `tcp_quickack`, `keepalive`, `tcp_keepalive_time`, `tcp_keepalive_interval`, `tcp_keepalive_retries`, `tcp_user_timeout`, `tcp_congestion`, `tcp_mss`, `tcp_notsent_lowat`, `tcp_thin_linear_timeouts`, `tcp_defer_accept` |
| UDP | `broadcast`, `udp_segment`, `join_multicast_v4`, `leave_multicast_v4`, `join_ssm_v4`, `leave_ssm_v4`, `join_multicast_v6`, `leave_multicast_v6`, `multicast_if_v4`, `multicast_if_v6`, `multicast_ttl_v4`, `multicast_hops_v6`, `multicast_loop_v4`, `multicast_loop_v6`, `multicast_all_v4`, `multicast_all_v6` |
| Unix sockets | `passcred`, `passpidfd` |
| Any other | `other(level, number, value)`, as for `setsockopt(2)` |

Linux has all of these. One that a system does not have is refused with the kind `Unsupported`; the documentation of each method names the systems.

For a socket that exists already, of snap's or not, there is `ApplyOptions`. Its error says which option was refused:

```rust
use adaptif_gatotkaca_snap::net::{ApplyOptions, SocketOptions, TcpStream};

fn tune(stream: &TcpStream) -> std::io::Result<()> {
    SocketOptions::new().tcp_nodelay(true).tos_v4(0x10).apply(stream).map_err(|refused| {
        eprintln!("{refused}"); // the option IP_TOS was refused: ...
        refused.into()
    })
}
```

### For code that polls

`poll_accept`, `poll_read_buf`, `poll_readable` and `poll_writable` are for hand-written futures. A stream also implements `GatotkacaAsyncRead` and `GatotkacaAsyncWrite` of the
interface. For any other call of the standard library, await `readable()` or `writable()` and try the call on the socket from `get_ref()`, which never blocks.

## Files

`SnapFs` runs the calls of `std::fs` on the blocking pool, by the traits `GatotkacaFs` and `GatotkacaFile`. A buffer is given away and comes back with the result.
A read fills the free capacity of the `Vec`, behind what it holds, so `Vec::with_capacity` says how much:

```rust
use adaptif_gatotkaca_runtime::fs::{GatotkacaFile, GatotkacaFs};
use adaptif_gatotkaca_snap::{RuntimeConfig, SnapFs, SnapRuntime};

fn main() -> std::io::Result<()> {
    let runtime = SnapRuntime::new(&RuntimeConfig::default())?;
    let fs = SnapFs::new(&runtime.handle());
    let path = std::env::temp_dir().join(format!("snap-readme-{}", std::process::id()));
    runtime.block_on(async {
        fs.write(&path, "hello").await?;
        assert_eq!(fs.read_to_string(&path).await?, "hello");

        let file = fs.open(&path).await?;
        let (result, buf) = file.read_exact_at(Vec::with_capacity(4), 1).await;
        result?;
        assert_eq!(buf, b"ello");
        fs.remove_file(&path).await
    })
}
```

- **On `SnapFs`:** `open`, `create`, `create_new`, `open_with`, `read`, `read_to_string`, `write`, `copy`, `rename`, `hard_link`, `remove_file`, `create_dir`,
  `create_dir_all`, `remove_dir`, `remove_dir_all`, `read_dir`, `metadata`, `symlink_metadata`, `set_permissions`, `canonicalize`, `read_link`, `exists`.
- **On a file:** reads and writes at the cursor (`read`, `write_all`, `seek`, ...) or at an offset (`read_at`, `write_all_at`, ...), `sync_all`, `set_len`, `lock`
  and more. `read_bytes_at` gives a `Bytes`. `read_buf` and `read_buf_at` fill a `BytesMut` without zeroing it.
- A write that has completed has reached the operating system. There is no buffer of snap's to flush.
- On Windows a read or write at an offset moves the cursor, too. Do not mix the two there.

## Signals

```rust,no_run
use adaptif_gatotkaca_runtime::runtime::GatotkacaRuntimeHandle;
use adaptif_gatotkaca_runtime::signals::{GatotkacaSignalListener, GatotkacaSignals, Signal};
use adaptif_gatotkaca_snap::{RuntimeConfig, SnapRuntime};
use std::time::Duration;

fn main() -> std::io::Result<()> {
    let runtime = SnapRuntime::new(&RuntimeConfig::default())?;
    let signals = runtime.handle().signals();
    let mut terminate = signals.listen(Signal::Terminate)?;
    runtime.handle().spawn(async move {
        while terminate.recv().await.is_some() {
            println!("asked to stop");
        }
    });
    runtime.block_on(signals.ctrl_c())?;
    runtime.shutdown(Some(Duration::from_secs(5)));
    Ok(())
}
```

| `Signal` | unix | Windows |
|---|---|---|
| `Interrupt` | `SIGINT` | Ctrl-C |
| `Terminate` | `SIGTERM` | the console closes |
| `Hangup` | `SIGHUP` | `Unsupported` |

Nothing is installed until something listens. From then on snap's handler replaces the one that the process had, and stays.

## Other descriptors

To wait for something that is no socket of snap's, such as a pipe or a socket of a C library, take `handle.readiness()` of the interface.
`register` is `unsafe`: the descriptor has to stay open while the registration lives. The documentation of
[`adaptif_gatotkaca_runtime::readiness`](https://docs.rs/adaptif-gatotkaca-runtime) has the contract.

## Errors

- What the system refuses is the system's own `std::io::Error`.
- What snap itself refuses is a `contracts::error::SnapError`, turned into an `io::Error`. It allocates nothing, so its text is that of its kind. These are the ones to know:

| Kind | Means |
|---|---|
| `NotConnected` | the runtime was shut down (or, from the system, that the socket is not connected) |
| `WouldBlock` | a time limit is over, or the socket is in non-blocking mode |
| `TimedOut` | the limit of `connect_timeout` is over |
| `ResourceBusy` | the system gave no thread, or `into_socket` was called while there is another handle of the socket |
| `InvalidInput` | an argument that cannot be right, or no address |
| `Unsupported` | this system does not have it |

- `JoinError` says how a task ended: `is_cancelled()`, `is_panic()`, `try_into_panic()`, `refusal()`.

## Code for any runtime

Snap implements the interface [`adaptif-gatotkaca-runtime`](https://crates.io/crates/adaptif-gatotkaca-runtime). Code that is written against its traits runs on every
runtime that has them.

| Trait | Snap's type |
|---|---|
| `OwnedRuntime` | `SnapRuntime` |
| `GatotkacaRuntimeHandle`, `GatotkacaTimer` | `SnapHandle` |
| `GatotkacaNet` | `SnapNet`, from `SnapNet::new(&handle)` |
| `GatotkacaFs` | `SnapFs`, from `SnapFs::new(&handle)` |
| `GatotkacaSignals`, `GatotkacaReadiness`, `GatotkacaCancellationToken` | from `signals()`, `readiness()`, `shutdown_token()` of the handle |
| `GatotkacaTaskLocal` | the keys of `task_local!` |
| `BlockingExecutor`, of `adaptif-gatotkaca-threadpool-interface` | from `blocking_pool()` of the handle |

```rust
use adaptif_gatotkaca_runtime::net::{GatotkacaListener, GatotkacaNet, GatotkacaStreamRead, GatotkacaStreamWrite, ListenOptions};
use adaptif_gatotkaca_snap::{RuntimeConfig, SnapNet, SnapRuntime};
use std::io;

/// Any listener of any runtime, for TCP or Unix.
async fn echo_once<L: GatotkacaListener>(listener: &L) -> io::Result<()> {
    let (mut stream, _peer) = listener.accept().await?;
    let (count, buf) = stream.read(Vec::with_capacity(4096)).await;
    count?;
    stream.write_all(buf).await.0
}

fn main() -> io::Result<()> {
    let runtime = SnapRuntime::new(&RuntimeConfig::default())?;
    let net = SnapNet::new(&runtime.handle());
    runtime.block_on(async {
        let listener = net.bind_tcp(([127, 0, 0, 1], 0).into(), ListenOptions::new()).await?;
        let address = listener.local_addr()?;
        let server = runtime.handle().spawn(async move { echo_once(&listener).await });
        let mut client = net.connect_tcp(address).await?;
        client.write_all(b"ping".to_vec()).await.0?;
        let (count, buf) = client.read(Vec::with_capacity(16)).await;
        assert_eq!((count?, &buf[..]), (4, &b"ping"[..]));
        server.await.expect("the task ended")
    })
}
```

**The two shapes of a socket.** The interface and the standard library have methods of the same names with other arguments: `read` takes a `Vec` in the one and a slice in the other. So what
`SnapNet` makes has the calls of the interface, and `net::TcpStream` and its like have those of the standard library. `into()` turns one into the other, and costs nothing.

`adaptif_gatotkaca_runtime::declare_runtime!(pub SnapRuntime)` declares a runtime for the whole process, with `install` and `get`.

## Crates that need tokio

This repository also holds a package named `tokio`, in `tokio-shim/`: tokio's API, as of 1.55.1, on snap. An application patches it in. Then every crate in its build that asks for tokio gets this one. Those
crates stay unchanged, and the real tokio is not compiled.

It cannot be on crates.io, where the name is tokio's, so cargo takes it from this repository.

### Set it up

In the `Cargo.toml` at the root of the workspace:

```toml
[dependencies]
adaptif-gatotkaca-snap = "0.4"
reqwest = "0.13"

[patch.crates-io]
tokio = { git = "https://github.com/csatrio/adaptif-gatotkaca-snap", tag = "v0.4.0" }
```

**The tag is that of the snap you use.** The package takes its snap from crates.io, in the version of its tag, so it shares the one of your application.

Then check that the patch is used:

```sh
cargo update tokio     # if there is a Cargo.lock already: it still names the real one
cargo tree -i tokio    # must show one version, which ends in +snap.5
```

**Do not skip the check.** If the patch does not fit, cargo only warns, and builds the real tokio. See [If something goes wrong](#if-something-goes-wrong).

### On a runtime of snap's

`reqwest` finds the runtime it is polled on. There is nothing to call at the start:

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

`tokio::spawn`, `tokio::time::sleep` and the rest work there too, beside snap's own calls: it is one runtime with two APIs. On a thread that is not in the
runtime, `handle.enter()` makes them work, as with tokio.

### An application written for tokio

It needs the patch, its own `tokio = "1"`, and no change to its code. It need not name snap at all:

```toml
[dependencies]
tokio = { version = "1", features = ["io-util", "macros", "net", "rt-multi-thread", "time"] }

[patch.crates-io]
tokio = { git = "https://github.com/csatrio/adaptif-gatotkaca-snap", tag = "v0.4.0" }
```

```rust,ignore
use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};

#[tokio::main]
async fn main() -> std::io::Result<()> {
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let address = listener.local_addr()?;
    let server = tokio::spawn(async move {
        let (mut stream, _peer) = listener.accept().await?;
        let mut buf = [0; 16];
        let count = stream.read(&mut buf).await?;
        stream.write_all(&buf[..count]).await
    });

    let mut client = TcpStream::connect(address).await?;
    client.write_all(b"ping").await?;
    let mut buf = [0; 4];
    tokio::select! {
        result = client.read_exact(&mut buf) => { result?; }
        () = tokio::time::sleep(Duration::from_secs(5)) => panic!("no answer"),
    }
    assert_eq!(&buf, b"ping");
    server.await?
}
```

`tokio::runtime::Runtime` and `Builder` make a runtime of snap's. Inside it `SnapHandle::try_current()` gives snap's handle, for whoever wants both.

### A web server with `salvo`

`salvo` 1.3.1 compiles with every feature, and serves HTTP/1 and HTTP/2 over TLS:

```toml
[dependencies]
salvo = { version = "1.3.1", default-features = false, features = ["http1", "http2", "ring", "rustls", "server"] }
tokio = { version = "1", features = ["macros", "rt-multi-thread"] }

[patch.crates-io]
tokio = { git = "https://github.com/csatrio/adaptif-gatotkaca-snap", tag = "v0.4.0" }
```

```rust,ignore
use salvo::conn::rustls::{Keycert, RustlsConfig};
use salvo::prelude::*;

#[handler]
async fn hello() -> &'static str {
    "hello from snap"
}

#[tokio::main]
async fn main() {
    let config = RustlsConfig::new(Keycert::new().cert_from_path("cert.pem").unwrap().key_from_path("key.pem").unwrap());
    let acceptor = TcpListener::new("127.0.0.1:8443").rustls(config).bind().await;
    Server::new(acceptor).serve(Router::new().get(hello)).await;
}
```

### `tokio-util`, `tokio-rustls` and another TLS library

The crates of crates.io work on the package as they are, and no patch is needed for them. The repository
[adaptif-gatotkaca-tokio-shim](https://github.com/csatrio/adaptif-gatotkaca-tokio-shim) has both as well, for one thing that upstream does not have: its `tokio-rustls` takes another TLS
library than rustls. Patch them in beside `tokio` if you need that:

```toml
[patch.crates-io]
tokio = { git = "https://github.com/csatrio/adaptif-gatotkaca-snap", tag = "v0.4.0" }
tokio-rustls = { git = "https://github.com/csatrio/adaptif-gatotkaca-tokio-shim", tag = "v2.1.0" }
tokio-util = { git = "https://github.com/csatrio/adaptif-gatotkaca-tokio-shim", tag = "v2.1.0" }
```

| To change | Do this |
|---|---|
| the cryptography beneath rustls | choose the feature `ring` or `aws_lc_rs` of `tokio-rustls`, or give the config a `CryptoProvider` of your own. This works with the crate of crates.io, too |
| rustls itself, for a fork with the same API | `[patch.crates-io] rustls = ...` |
| the TLS library | implement the traits of `tokio_rustls::source` in the patched `tokio-rustls` |

A crate that names rustls's own types, as salvo does, stays with rustls. For such a crate only the first two rows apply.

### What is there

| Feature | Module | What it has |
|---|---|---|
| always | `io` | `AsyncRead`, `AsyncWrite`, `AsyncBufRead`, `AsyncSeek`, `ReadBuf` |
| | `task::coop` | the cooperative budget |
| | | `pin!` |
| `io-util` | `io` | the `...Ext` traits, `BufReader`, `BufWriter`, `BufStream`, `copy`, `copy_buf`, `copy_bidirectional`, `duplex`, `simplex`, `split`, `join`, `empty`, `repeat`, `sink` |
| `macros` | | `select!`, `join!`, `try_join!`, `#[tokio::main]`, `#[tokio::test]` |
| `rt` | `runtime` | `Runtime`, `LocalRuntime`, `Builder`, `Handle`, `RuntimeMetrics` (workers and living tasks) |
| | `task` | `spawn`, `spawn_blocking`, `spawn_local` on a `LocalRuntime`, `block_in_place`, `yield_now`, `unconstrained`, `JoinSet`, `AbortHandle`, `task_local!` |
| `rt-multi-thread` | `runtime` | `Builder::new_multi_thread` |
| `net` | `net` | `TcpListener`, `TcpStream`, `TcpSocket`, `UdpSocket`, `UnixListener`, `UnixStream`, `lookup_host` |
| `sync` | `sync` | `Mutex`, `RwLock`, `Semaphore`, `Notify`, `OnceCell`, `mpsc`, `oneshot`, `broadcast`, `watch` |
| `time` | `time` | `sleep`, `sleep_until`, `timeout`, `timeout_at`, `interval`, `interval_at`, `Instant` |
| `fs` | `fs` | `File`, `OpenOptions`, `DirBuilder`, `read_dir`, and the functions of `tokio::fs` |
| `full` | | all of these |

978 of tokio's and `tokio-util`'s own tests pass on it: those that use nothing the package lacks.

### What is not there

Using one of these is an error of the compiler:

- the modules `process` and `signal`, and `stdin`, `stdout` and `stderr` of `io`. For signals use [snap's](#signals);
- `sync::Barrier`, `LocalSet`, `UnixDatagram`, `io::unix::AsyncFd`;
- the clock that stands still in tests (`time::pause`, `start_paused`);
- the options of `#[tokio::main]` and `#[tokio::test]` other than `flavor`, `worker_threads` and `crate`;
- some methods. `TcpStream` has no `into_split`, `peek`, `try_read` or `readable`: `tokio::io::split` works on every stream. `mpsc` has no `recv_many`, `blocking_send`,
  `blocking_recv`, `send_timeout` or `downgrade`, and of the permits only `reserve_owned`.

Two things compile and then fail with the error kind `Unsupported`: connecting a `TcpSocket` that was bound to an address first, and opening a named pipe on Windows.

If a crate needs something that is missing, please open an issue. What `gatotkaca-web`, `reqwest` and `salvo` need is there.

### What behaves differently

- **I/O and timers are always on.** `enable_all`, `enable_io` and `enable_time` do nothing.
- **`Handle::block_on` runs the tasks** of a current-thread runtime, as `Runtime::block_on` does. In tokio it would wait for somebody else to run them.
- **Compiler messages name other types**, such as `adaptif_gatotkaca_tokio_shim::net::TcpStream<Backend>` for `tokio::net::TcpStream`, which is an alias.

### If something goes wrong

| What you see | Why, and what to do |
|---|---|
| `cargo tree -i tokio` shows a version without `+snap`, or cargo warns "patch `tokio` was not used" | `Cargo.lock` still names the real one: `cargo update tokio`. If that does not help, a crate asks for a feature that the package does not declare (`process`, `signal`, `io-std`, `test-util`, `parking_lot`, `tracing`), or for a newer tokio than 1.55.1. Then cargo drops the patch. `cargo tree -i tokio -e features` shows who asks for what: turn it off there |
| "there is no reactor running" though a runtime runs | there are two snaps in the build (`cargo tree -d`). Let your `adaptif-gatotkaca-snap` have the version of the tag |
| the same, and you take snap from git or a folder | patch `adaptif-gatotkaca-snap` and `gatotkaca-snap-io` to that place as well |
| the linker misses a name that begins with `__adaptif_gatotkaca_tokio_shim` | a crate depends on `adaptif-gatotkaca-tokio-shim` alone. It has to depend on `tokio` |

### Tested with

On Linux: `gatotkaca-web`'s whole test suite but for three tests, `reqwest` 0.13 and `salvo` 1.3.1. `reqwest` compiles with every feature; `http3` and `hickory-dns` have not been run. For Windows and macOS `reqwest` has only been
compiled, and `salvo` not even that.

## Upgrading from 0.4

An application that uses the library alone changes nothing. Who names `gatotkaca-snap-timer` takes `gatotkaca-snap-io` in its place, and writes
`gatotkaca_snap_io::timer` where it wrote `gatotkaca_snap_timer`: the names in it are the same.

## Upgrading from 0.3

An application that uses the library alone changes the version, and nothing else. The `tokio` package needs the tag `v0.4.0`. Who names one of the other crates takes its new
name: `gatotkaca-snap-contracts`, `-io` and `-task` in the place of `adaptif-gatotkaca-snap-contracts`, `-io` and `-task`, and `gatotkaca-snap-timer` in that of `gk-snap-timer`.

## Upgrading from 0.2

An application that uses the library alone changes the version, and nothing else: timers behave as before.

- **`tokio` package:** its tag has to be that of the new version, `v0.4.0`.
- **`gatotkaca-snap-timer`, if you name it yourself:** the wheel is now in `adaptif-gatotkaca-timers`, and this crate only drives it (after 0.4 it is the module `gatotkaca_snap_io::timer`). `Timer`, `TimerHandle` and the errors are those of that crate,
  re-exported as `gatotkaca_snap_timer::shared`. `TimerThread::start` starts the thread, and `timers()` of it gives the `GlobalTimer` that makes timers.
- **`Reactor::with_timers` and `Reactor::timers`** of `gatotkaca-snap-io` have a `GlobalTimer` in the place of a `TimerHandle`.

## Upgrading from 0.1

The compiler finds all but the last three of these:

- **`net::TcpStream`, `TcpListener`, `UdpSocket` and the Unix ones have the standard library's calls now.** What `SnapNet` makes still has those of the interface, but its type is
  `<SnapNet as GatotkacaNet>::TcpStream`. `into()` turns one into the other.
- **`Stream::socket()`** gives a reference to the `Async`, and not to an `Arc` of it.
- **`blocking_pool()`**: the trait `BlockingExecutor` is in the crate `adaptif-gatotkaca-threadpool-interface` now. The interface is `adaptif-gatotkaca-runtime` 0.7.
- **`tokio` package:** remove the line that patches `adaptif-gatotkaca-snap`. Only `tokio` is patched now.
- **Kinds of errors changed.** After the shutdown it is `NotConnected`, and without a thread or for a socket with another handle `ResourceBusy`; they were `Other`. Snap's errors have no text of their own any more.
- **A timer on Linux may be up to about 2 ms late**; it was some µs.

`docs/CHANGELOG.md` in the repository has all changes.

## Design

- **Few dependencies.** The standard library comes first. [`mio`](https://crates.io/crates/mio) waits for the system's events, and
  [`adaptif-gatotkaca-threadpool`](https://crates.io/crates/adaptif-gatotkaca-threadpool) has the threads, and
  [`adaptif-gatotkaca-timers`](https://crates.io/crates/adaptif-gatotkaca-timers), which the Gatotkaca runtimes share, the timers.
- **smol's way of working**, adapted onto the standard library. [PARITY.md](PARITY.md) lists how smol works and what snap does. No smol crate is a dependency.
- **Two pools:** one for tasks, where a thread serves any number of waiting tasks, and one for blocking calls, so that these can never take the threads of the tasks. A thread that has nothing to
  run waits for I/O and signals itself; one more steps in when all are busy.
- **Timer wheels:** one for each thread, driven by its own polls, and one for the timer thread, which also fires what a busy thread is late with. The wheel itself is that of
  `adaptif-gatotkaca-timers`, which has no thread and no clock; the module `timer` of `gatotkaca-snap-io/` brings both, without a lock of its own.
- **No unsafe code** but in the crates made for it: `gatotkaca-snap-task/` and `gatotkaca-snap-io/`, whose module `timer` forbids it again.

### How fast it builds and runs

A clean build of a program that spawns one task, on a six-core Linux desktop (2026-12-29, the median of three):

| | snap | tokio 1.55.0 | smol 2.0.2 |
|---|---|---|---|
| debug | 2.63 s | 4.34 s | 4.31 s |
| release | 3.09 s | 5.84 s | 5.42 s |
| build after a change to the program | 0.21 s | 0.21 s | 0.22 s |

With a filled compiler cache (`sccache`) snap was the slowest in this measurement, because its crates were local folders, which `sccache` does not keep.

At run time, in the last full comparison on that machine (2026-12-27, an earlier state of snap), tokio was ahead at waking tasks and at TCP round trips, snap at blocking calls; smol was close to snap with one thread and
mostly behind it with twelve. `docs/NOTES.md` in the repository has all figures, and how they were taken.

## Workspace

| Crate | Folder | Holds |
|---|---|---|
| `adaptif-gatotkaca-snap` | `.` | the library |
| `gatotkaca-snap-contracts` | `gatotkaca-snap-contracts/` | shared structs and traits, on the standard library alone: configuration, socket options, errors |
| `gatotkaca-snap-task` | `gatotkaca-snap-task/` | the task, adapted from async-task |
| `gatotkaca-snap-io` | `gatotkaca-snap-io/` | the reactor, sockets and signals, adapted from async-io and async-net; and, as its module `timer`, what drives the timers: each thread its own, a timer thread the rest |
| `tokio` (not on crates.io) | `tokio-shim/` | snap as the runtime under [adaptif-gatotkaca-tokio-shim](https://github.com/csatrio/adaptif-gatotkaca-tokio-shim), which has tokio's API without a runtime |

An application names only the first. It re-exports the second as `contracts`.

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
