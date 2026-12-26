# Architecture

The library `adaptif-gatotkaca-snap`: a runtime that implements the interface `adaptif-gatotkaca-runtime` 0.6.0, all of it except TLS:
`SnapNet`'s acceptor type has no value, so `accept_tls` cannot be called.

## Threads

- Whoever waits polls: a worker without a task, a thread of local tasks, or one in `block_on` waits for I/O, timers and signals itself, and
  goes on with what it saw. One at a time does; the others sleep. After 500 µs without an event of its own a thread leaves it to the next.
- `snap-admin`, one thread for each runtime: polls when nobody else does, for example while every worker computes.
- `snap-task`, a `GkThreadPool`: polls tasks. `workers` long jobs of it, one for each CPU by default, started with the first task, each take a task, poll
  it once and take the next. A task woken by a running one is next on the same thread. A task that waits holds no thread, so one thread
  serves any number of them.
- `snap-blocking`, the `BlockingPool` of `pool/`: `spawn_blocking`. A blocking call is a task, and the task itself is the pool's job: it
  goes into the lane that the calling thread has in the pool, and a thread of the pool runs it. One thread at first, one more whenever a
  job is taken while no other thread is idle, up to the limit (512), and gone again after 10 s idle. More calls than threads wait in the
  lanes. At the shutdown the queued mandatory calls run, and the others are dropped, which cancels them.
- One more thread for each worker index, a long job of `snap-task` started on first use: futures that are not `Send`.
- A current-thread runtime has no workers: the thread in `block_on` runs the queue.

## The way of a task

1. Woken or spawned by a running task: next on the same thread. A second one moves the first to the worker's lane.
2. Woken by an event that a worker saw: that worker's lane.
3. From any other thread, or when a lane is full (512): the shared queue.

A worker looks into its lane, the shared queue, and the lanes of the others, and takes half of what it finds there; every 64 tasks it takes
from the shared queue as well. Each lane has a lock of its own, which two threads want at once only when one steals.

## Modules

| Module | Holds |
|---|---|
| `executor` | the workers, pinned threads, the list of living tasks, shutdown |
| `queues` | a lane for each worker, the shared queue, stealing, and which worker is woken |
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
- `io/`: the reactor, and the `Parker` with which a thread waits and polls it, adapted from async-io on `polling`: `Async` sockets, timers, signals, and the interface's
  readiness. It starts no thread.
- `tokio-shim/`: the package `tokio`, for `[patch.crates-io]`. `io` and most of `time` are tokio's files; `sync` is written on std's locks;
  `runtime`, `task`, `net` and `Sleep` are thin over snap. Nothing depends on it, and `cargo build` leaves it out.
- `contracts/`: `RuntimeConfig`, `JoinError`, `TaskHandle`, `Spawn`.
- `pool/`: lock-free queues, copied from `adaptif-gatotkaca-threadpool`: a ring that grows, with an `Owner` (push, pop the oldest) and
  `Stealer`s (take half at once into their own ring), a table of rings with a lane for each producer, the state word of idle workers
  and a bitmap; and on these the `BlockingPool`: threads that grow and shrink over the lanes, woken by tokio's protocol, with jobs of
  the caller's own type (`Job`). One dependency, `crossbeam-utils`. The library's blocking pool is this one (`docs/QA.md`, R39); the
  scheduler will be built on the ring (R33).

`pool-loom/` is a workspace of its own for the loom models of `pool/` (`just loom`). `web-tests/` is a workspace of its own for tests that need other projects. `just test-parity` compares `io` with the real async-net.
`just test-web` runs the suite of `gatotkaca-web` on the shim; `just test-web-direct` puts `web-tests/engine/` in the place of the engine its
tests bring, so their servers use `SnapRuntime`, `SnapNet` and `SnapFs` and only their clients the shim. `just bench` compares speed and build
times with tokio and smol.

Build and test: `just build`, `just test`, `just miri`, `just loom`, `just check-cross`, `just stress`. `tests/runtime/interface.rs` holds
the interface crate's own behaviour tests, `tests/runtime/snap.rs` what snap promises beyond them.
