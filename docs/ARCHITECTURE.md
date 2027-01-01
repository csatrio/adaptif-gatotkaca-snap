# Architecture

The library `adaptif-gatotkaca-snap`: a runtime that implements the interface `adaptif-gatotkaca-runtime` 0.7.0, all of it except TLS:
`SnapNet`'s acceptor type has no value, so `accept_tls` cannot be called.

## Threads

- Whoever waits polls: a worker without a task, a thread of local tasks, or one in `block_on` waits for I/O and signals itself, and
  goes on with what it saw. One at a time does; the others sleep. After 500 µs without an event of its own a thread leaves it to the next.
- `snap-admin`, one thread for each runtime: polls when nobody else does, for example while every worker computes.
- Each of these threads has a timer wheel of its own for local timers: timeouts and deadlines, which mostly bound an operation of a socket. It
  waits no longer than until the first, and looks after each task. A local timer moves to the thread that polls it next. If a thread
  blocks in place or ends, the tasks that wait for its timers are woken and register them elsewhere.
  If it does not come back from a poll, `snap-timer` fires its timers 2 ms after their time (`gatotkaca-snap-core/src/timer/watch.rs`; R110).
- `snap-timer`, one thread for each runtime: the same wheel for global timers, which are sleeps, intervals and timed callbacks. It waits in
  mio's poll, on a poller of its own.
- `snap-task`, a `GkThreadPool`: polls tasks. `workers` long jobs of it, one for each CPU by default, started with the first task, each take a task, poll
  it once and take the next. A task woken by a running one is next on the same thread. A task that waits holds no thread, so one thread
  serves any number of them.
  Which thread is which worker, or has the local tasks, is a list of roles in the executor: from it snap sees when the system refused a thread, and
  cancels the tasks that wait for it.
- `snap-blocking`, a second `GkThreadPool`: `spawn_blocking`. More calls than threads wait in the pool's own queue. It always keeps one thread. While every worker blocks in
  place and the system refuses the threads for their places, that one runs their tasks, in turns with the blocking calls (`Executor::stand_in`; R111).
- One more thread for each worker index, a long job of `snap-task` started on first use: futures that are not `Send`.
- A current-thread runtime has no worker threads: the thread in `block_on` runs the queue, and `worker_count()` is 1. Tasks pinned by
  `spawn_local` or `spawn_local_on` still run on a thread of their worker index, not on the one in `block_on`.

## The way of a task

1. Woken or spawned by a task that a worker polls: next on the same thread, after that poll. A second one takes that place and moves the
   first to the worker's lane. At most three run in a row, on the budget of the poll they came from: one more, or one that finds the budget
   used up, goes to the lane. So does a task woken during its own poll. Inside `block_in_place` the thread counts as no worker: what is woken
   there, and what was waiting to be next, goes to the shared queue.
2. Woken by an event that a worker saw: that worker's lane.
3. From any other thread, or when a lane is full (512): the shared queue.

A worker looks into its lane, the shared queue, and the lanes of the others, and takes half of what it finds there; every 64 tasks it takes
from the shared queue as well. Each lane has a lock of its own, which two threads want at once only when one steals.

## The way of the bytes

- In: the system writes into the free room of the caller's buffer, a `BytesMut` or any `BufMut`, which nobody zeroes before. The operation is
  tried first; only when something is there does the system touch the buffer. `split` takes out what came, and `reserve` uses the memory again.
- Out: from the slice, the `Vec` or the `Bytes` itself. A `BytesMut` is sent with `freeze`.
- Files take the buffer by value, since the blocking pool has it meanwhile, and hand it back.

## Sockets

- `net::Stream`, `Listener` and `Datagram` are handles of one `Shared`: the socket of `core` and its modes. `Clone` gives another handle. Their `Shape` says whether
  their methods are those of std (`net::TcpStream`) or only the traits of the interface (`SnapNet::TcpStream`), and is nothing at run time.
- An `async` call named as in std goes through `Shared::run`: it takes one operation from the budget and tries the call of std on the non-blocking socket. Only if
  that says `WouldBlock` does it wait for the reactor.
- The modes (limits of time, non-blocking) are looked at after that `WouldBlock`, but for one load before it. They do not exist until somebody sets one, and
  `try_clone` shares them, as the system does. A limit is a local timer, set when the call first has to wait. When it is over the call is tried once more, so
  the error is the system's own.
- The poll calls of the interface do not look at the modes: they keep their `Ready` between polls and nobody can tell when such a call began.
- What is made with options takes the steps of std's `bind` itself, in `gatotkaca-snap-core/src/connect.rs`, with the options in between; without any it is std's `bind`.
- A Unix socket whose peer or listener is full can be told nothing by the system: `Pauses` tries again after 1, 2, 4 and then every 8 ms.

## Modules

| Module | Holds |
|---|---|
| `executor` | the workers, pinned threads, the list of living tasks, shutdown |
| `queues` | a lane for each worker, the shared queue, stealing, and which worker is woken |
| `block_on` | one future on the calling thread, and the queue of a current-thread runtime |
| `context` | thread-locals: the current runtime, and which worker a thread is |
| `budget` | 128 operations per poll; tasks that run in a row share them |
| `cancellation` | tokens |
| `sync` | locks that ignore poisoning: nothing runs user code under them |
| `timers`, `task_local` | sleeps, timeouts, intervals, deadlines, timed callbacks; the `task_local!` macro |
| `fs` | `std::fs` on the blocking pool |
| `net` | the sockets of `core` in the shape of std's and in that of the interface: `stream`, `listener`, `datagram`; `shape` is the mark on their types, `shared` what the handles of a socket have in common |
| `interface` | the interface's traits on the types of this crate, signals, the blocking pool |
| `handle`, `runtime` | the public types |

## Crates

- `gatotkaca-snap-core/`: the reactor, and the `Parker` with which a thread waits and polls it, adapted from async-io on `mio`: `Async` sockets, signals, and the interface's
  readiness. Only `poller.rs` and `sys.rs` know `mio`, and `timer/global.rs` for its own wait. The reactor starts no thread.
- `gatotkaca-snap-core/src/task/`: the module `task` of that crate: what an executor is built from, adapted from async-task. `spawn` gives a `Runnable` (one poll) and a `JoinHandle`; a `Schedule` receives the task
  whenever it is woken, and is told when its future is gone.
- `gatotkaca-snap-core/src/timer/`: the module `timer` of that crate (R116), which forbids unsafe code and knows nothing of the reactor: what drives the timer wheels of `adaptif-gatotkaca-timers`, which have no thread or clock: `local`, the wheel of a
  thread; `TimerThread`, which owns the other wheel, and `GlobalTimer`, its name and a `TimerGlobal` (`LocalDriver`, the guard of a polling thread, is a `TimerLocal`); `watch`, how that thread helps the others. The timers are of the types of that crate alone, so another runtime can put its
  own into the wheel of `TimerThread` (`SnapHandle::timer_wheel`), and `Sleep` and the like can wait in that of another runtime (`with_wheel`).
- `tokio-shim/`: the package `tokio`, for `[patch.crates-io]`. The API is in `adaptif-gatotkaca-tokio-shim`, a crate of a repository of its own that
  knows no runtime: `io`, `sync` and `fs`, and `runtime`, `task`, `net` and `time`, generic over traits. `Backend` implements those
  on `SnapHandle` (`runtime_impl.rs`, `task_impl.rs`, `net_impl.rs`), and `tokio!` writes tokio's modules with it, as type aliases and thin
  functions, and exports its macros. The feature `macros` brings `tokio-macros` and `syn` 3 (`docs/QA.md`, R106). The linker joins the budget of that crate to snap's. Nothing depends on `tokio-shim`, and `cargo build` leaves it out:

  ```text
  application ──> tokio (tokio-shim/) ──> adaptif-gatotkaca-tokio-shim ──> bytes, pin-project-lite
       └──────────────────┴─────────────> adaptif-gatotkaca-snap
  ```
- `gatotkaca-snap-contracts/`: `config` with `RuntimeConfig`; `error` with `SnapError`, every error of snap's own; `socket` with `SocketOptions`, which is data; `task` with `JoinError`, `TaskHandle`, `Spawn`.

`web-tests/` is a workspace of its own for tests that need other projects. `just test-parity` compares the reactor of `core` with the real async-net.
`just test-reqwest` sends requests of `reqwest`, on the shim, to a server of std's; `web-tests/reqwest/` is a workspace of its own for it. `just test-salvo` compiles `salvo` with every
feature, on the shim and on the `tokio-util` and `tokio-rustls` of that other repository, and sends requests over TLS, with each crypto provider.
`just test-web` runs the suite of `gatotkaca-web` on the shim; `just test-web-direct` puts `web-tests/engine/` in the place of the engine its
tests bring, so their servers use `SnapRuntime`, `SnapNet` and `SnapFs` and only their clients the shim. `just bench` compares speed and build
times with tokio and smol.

`loom-models/` is a workspace of its own as well (R117): `task/` and `io/` there compile files of `gatotkaca-snap-core/src/task/` and `gatotkaca-snap-core/src/` by path, with a module
`sync` that has loom's types in the place of the crate's own `sync.rs`, which has std's. `task/` wraps the task files as the module `task`; `io/` brings a poller, a clock that stands still, and
stubs for signals and timers; `core/` joins them under the crate name for `executor/`.
`executor/` there does the same for the library (R118): `src/queues.rs`, `executor.rs`, `block_on.rs`, `context.rs`, `budget.rs`, `cancellation.rs` and `sync.rs`, which take their
atomics, locks, thread-locals, clock and map from `src/primitives.rs`. It runs them on the task and the reactor of the other model crates, and on a thread pool of its own.
`just loom` runs the models of two threads, `just loom full` those of three parties too.

Build and test: `just build`, `just test`, `just miri`, `just loom`, `just stress`. The library's tests are modules of `tests/runtime/`, named in
`src/tests.rs` and compiled into its test target under `cfg(test)`. `tests/runtime/interface.rs` holds
the interface crate's own behaviour tests, `tests/runtime/snap.rs` what snap promises beyond them. `tests/runtime/as_std.rs` runs the same scenarios on the sockets
of std and on ours and compares what they saw (`SHOW=1` with `--nocapture` prints it); `tests/runtime/sockets.rs` has what that cannot see;
`tests/runtime/executor.rs`, `queues.rs` and `cancellation.rs` test the executor, its queues and the cancellation token.