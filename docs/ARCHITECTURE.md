# Architecture

The library `adaptif-gatotkaca-snap`: a runtime that implements the interface `adaptif-gatotkaca-runtime` 0.6.0, all of it except TLS:
`SnapNet`'s acceptor type has no value, so `accept_tls` cannot be called.

## Threads

- Whoever waits polls: a worker without a task, a thread of local tasks, or one in `block_on` waits for I/O, timers and signals itself, and
  goes on with what it saw. One at a time does; the others sleep. After 500 µs without an event of its own a thread leaves it to the next.
- `snap-admin`, one thread for each runtime: polls when nobody else does, for example while every worker computes.
- `snap-worker-<i>`, threads of the runtime's own: poll tasks. `workers` of them, one for each CPU by default, started with the runtime and
  joined at its shutdown. Each takes a task, polls it once and takes the next. A task woken by a running one is next on the same thread. A
  task that waits holds no thread, so one thread serves any number of them. What a worker owns is its *place*: its ring of tasks and what
  it keeps between two searches, in a thread-local.
- `snap-blocking`, the `BlockingPool` of `pool/`: `spawn_blocking`. A blocking call is a task, and the task itself is the pool's job: it
  goes into the lane that the calling thread has in the pool, and a thread of the pool runs it. One thread at first, one more whenever a
  job is taken while no other thread is idle, up to the limit (512), and gone again after 10 s idle. More calls than threads wait in the
  lanes. At the shutdown the queued mandatory calls run, and the others are dropped, which cancels them.
- `block_in_place` on a worker: the worker's place goes to a thread of the blocking pool, which is that worker while the poll lasts.
  When the poll has returned, the worker's own thread takes the place back, as soon as the other one is between two tasks, and that one
  returns to its pool. At most `max_blocking_threads` threads are inside such a poll at a time; one more keeps its place and blocks it.
- `snap-pinned-<i>`, one more thread for each worker index, started on first use and joined at the shutdown: futures that are not `Send`.
- A current-thread runtime has no workers: the thread in `block_on` runs the queue.

## The way of a task

1. Woken or spawned by a running task: next on the same thread, at most three in a row. A second one moves the first to the worker's ring.
2. Woken by an event that a worker saw: that worker's ring.
3. From any other thread, a pinned thread, a thread of the blocking pool or one inside `block_in_place`: the inject queue, a `VecDeque`
   behind a lock, which keeps the order in which one thread spawns.

A worker looks into its ring, then into the inject queue, of which it takes up to half along, and then, as one that searches, into the
rings of the others, from a random one on, and takes half of the first that has tasks; every 64 tasks it takes a share of the inject queue
as well. At most half of the workers that are awake search. A ring is lock-free and grows when it is full: there is no limit and no
overflow. Every 61 tasks a worker looks for events.

Who adds a task wakes a worker only if one sleeps and none searches; the last searcher that finds a task wakes the next if there is more;
and a worker that goes to sleep looks at the queues once more after it is counted as sleeping. The counts and the sleepers are `Sleepers`
of `pool/`: one word and a bitmap, no lock. A worker sleeps in `Executor::sleep`, on the `Parker` of `io/`, and is woken in
`Queues::wake`, by its index.

Every task that has not ended is in a list, for the shutdown. The list is in parts, each behind its own lock; a task's number says which
part, and a task is numbered by the part of the thread that spawns it, so a worker mostly takes a lock that is its own.

## Modules

| Module | Holds |
|---|---|
| `executor` | the worker threads and their loop, `block_in_place`, pinned threads, the list of living tasks, shutdown |
| `queues` | a worker's place (ring, search state) and its slot for the next task, the inject queue, stealing, who sleeps and who is woken, and the hand-over of a place between threads |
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
  whenever it is woken, and is told when its future is gone. `Slot` holds one `Runnable` without a lock: the task a worker runs next.
- `io/`: the reactor, and the `Parker` with which a thread waits and polls it, adapted from async-io on `polling`: `Async` sockets, timers, signals, and the interface's
  readiness. It starts no thread.
- `tokio-shim/`: the package `tokio`, for `[patch.crates-io]`. `io` and most of `time` are tokio's files; `sync` is written on std's locks;
  `runtime`, `task`, `net` and `Sleep` are thin over snap. Nothing depends on it, and `cargo build` leaves it out.
- `contracts/`: `RuntimeConfig`, `JoinError`, `TaskHandle`, `Spawn`.
- `pool/`: lock-free queues, copied from `adaptif-gatotkaca-threadpool`: a ring that grows, with an `Owner` (push, pop the oldest) and
  `Stealer`s (take half at once into their own ring), a table of rings with a lane for each producer, the state word of idle workers
  and a bitmap; and on these the `BlockingPool`: threads that grow and shrink over the lanes, woken by tokio's protocol, with jobs of
  the caller's own type (`Job`). And `Sleepers`: that wake protocol for a scheduler with threads and queues of its own. One dependency,
  `crossbeam-utils`. The library's blocking pool is this one (`docs/QA.md`, R39), and its scheduler is built on the ring and the
  sleepers (R41).

`pool-loom/` is a workspace of its own for the loom models of `pool/` (`just loom`). `web-tests/` is a workspace of its own for tests that need other projects. `just test-parity` compares `io` with the real async-net.
`just test-web` runs the suite of `gatotkaca-web` on the shim; `just test-web-direct` puts `web-tests/engine/` in the place of the engine its
tests bring, so their servers use `SnapRuntime`, `SnapNet` and `SnapFs` and only their clients the shim. `just bench` compares speed and build
times with tokio and smol.

Build and test: `just build`, `just test`, `just miri`, `just loom`, `just check-cross`, `just stress`. `tests/runtime/interface.rs` holds
the interface crate's own behaviour tests, `tests/runtime/snap.rs` what snap promises beyond them.
