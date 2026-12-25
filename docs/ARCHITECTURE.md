# Architecture

The library `adaptif-gatotkaca-snap`: a runtime that implements the interface `adaptif-gatotkaca-runtime`. In progress: tasks,
blocking calls, sockets, timers, signals and shutdown work; the interface's traits are not implemented yet.

## Threads

- `snap-admin`, one thread for each runtime: waits for I/O, timers and signals, and wakes the tasks that wait for them.
- `snap-task`, a `GkThreadPool`: polls tasks. Ready tasks wait in one `VecDeque`; at most `workers` threads, the seats, each take
  a task, poll it once and take the next. A task that waits holds no thread, so one thread serves any number of them.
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
| `handle`, `runtime` | the public types |

## Crates

- `task/`: what an executor is built from. `spawn` gives a `Runnable` (one poll) and a `JoinHandle`; a `Schedule` receives the task
  whenever it is woken, and is told when its future is gone.
- `io/`: the reactor that `snap-admin` runs, adapted from async-io on `polling`: `Async` sockets, timers, signals, and the interface's
  readiness. It starts no thread.
- `contracts/`: `RuntimeConfig`, `JoinError`, `TaskHandle`, `Spawn`.

`web-tests/` is a workspace of its own for tests that need other projects. `just test-parity` compares `io` with the real async-net.

Build and test: `just build`, `just test`, `just miri`, `just check-cross`.
