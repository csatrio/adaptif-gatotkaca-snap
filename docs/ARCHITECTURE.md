# Architecture

The library `adaptif-gatotkaca-snap`: a runtime that implements the interface `adaptif-gatotkaca-runtime` 0.6.0, all of it except TLS:
`SnapNet`'s acceptor type has no value, so `accept_tls` cannot be called.

## Threads

- `snap-admin`, one thread for each runtime: waits for I/O, timers and signals, and wakes the tasks that wait for them.
- `snap-task`, a `GkThreadPool`: polls tasks. Ready tasks wait in one `VecDeque`; at most `workers` threads, the seats, each take
  a task, poll it once and take the next. A task woken by a running one is next on the same thread, ahead of the queue. A task that waits holds no thread, so one thread serves any number of them.
- `snap-blocking`, a second `GkThreadPool`: `spawn_blocking`. More calls than threads wait in the pool's own queue.
- One thread for each worker index, a long job of `snap-task` started on first use: futures that are not `Send`.
- A current-thread runtime has no seats: the thread in `block_on` runs the queue.

## Modules

| Module | Holds |
|---|---|
| `executor` | the queue, the seats, pinned threads, the list of living tasks, shutdown |
| `block_on` | one future on the calling thread, and the queue of a current-thread runtime |
| `context` | thread-locals: the current runtime, and which worker a thread is |
| `budget` | 128 operations per poll |
| `cancellation` | tokens |
| `timers`, `task_local` | sleeps, timeouts, intervals, deadlines, timed callbacks; the `task_local!` macro |
| `fs`, `net` | `std::fs` on the blocking pool; the sockets of `io` in the shape of the interface |
| `interface` | the interface's traits on the types of this crate, signals, the blocking pool |
| `handle`, `runtime` | the public types |

## Crates

- `task/`: what an executor is built from. `spawn` gives a `Runnable` (one poll) and a `JoinHandle`; a `Schedule` receives the task
  whenever it is woken, and is told when its future is gone.
- `io/`: the reactor that `snap-admin` runs, adapted from async-io on `polling`: `Async` sockets, timers, signals, and the interface's
  readiness. It starts no thread.
- `tokio-shim/`: the package `tokio`, for `[patch.crates-io]`. `io` and most of `time` are tokio's files; `sync` is written on std's locks;
  `runtime`, `task`, `net` and `Sleep` are thin over snap. Nothing depends on it, and `cargo build` leaves it out.
- `contracts/`: `RuntimeConfig`, `JoinError`, `TaskHandle`, `Spawn`.

`web-tests/` is a workspace of its own for tests that need other projects. `just test-parity` compares `io` with the real async-net.
`just test-web` runs the suite of `gatotkaca-web` on the shim; `just test-web-direct` puts `web-tests/engine/` in the place of the engine its
tests bring, so their servers use `SnapRuntime`, `SnapNet` and `SnapFs` and only their clients the shim. `just bench` compares speed and build
times with tokio and smol.

Build and test: `just build`, `just test`, `just miri`, `just check-cross`, `just stress`. `tests/interface.rs` holds
the interface crate's own behaviour tests, `tests/snap.rs` what snap promises beyond them.
