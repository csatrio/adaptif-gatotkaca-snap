# pool

Scope: `adaptif-gatotkaca-snap-pool`. The root `AGENTS.md` applies as well.

- The lock-free queues that snap's scheduler and blocking pool are built on, and the blocking pool itself. A **modified copy** of
  `adaptif-gatotkaca-threadpool` 0.4.0 (`NOTICE`; local clone `~/rust-dev/adaptif-gatotkaca-threadpool`, read only), whose ring and
  wake protocol follow tokio's. snap's blocking calls run on `BlockingPool` (`docs/QA.md`, R39), and its scheduler gives each worker
  a ring and keeps a `Sleepers` (R41, R46).
- **Unsafe is allowed here**, with a `// SAFETY:` comment on every block. **One dependency**, `crossbeam-utils` without default
  features, for `CachePadded` and `Backoff` (user decision, R35). No other.
- The module docs of `src/ring.rs` are the specification of the ring: who writes `head`, and when a slot array may be read or freed.
  Read them before a change, and keep them true.
- The module docs of `src/blocking.rs` are the specification of the pool: the wake protocol, the sleepers, growth, shrinking and
  the shutdown, as in the source. A change there is a change to a protocol that has models: keep the two in step, line by line
  where the source has the line, and say in the table below what differs.
- The module docs of `src/sleepers.rs` are the specification of the scheduler's sleepers: the blocking pool's wake protocol over a
  fixed set of workers, which the caller's threads report to. Its fences, the order of bit and count, and the invariant are those of
  `blocking.rs`; keep the two in step.
- **A change to `ring.rs`, `lanes.rs`, `idle.rs`, `bitmap.rs`, `slots.rs`, `sleepers.rs` or `blocking.rs` runs `just loom` and `just miri`.** A model that fails is a finding,
  not a flake. A new operation, or a new pair of operations that can race, gets its model in `pool-loom/tests/models/`, small (one
  pair, two threads, one attempt each), and is shown to fail when the line it guards is weakened.
- **Every other module takes its atomics, `Arc`, cell, thread, parker and backoff from `src/sync.rs`**, not from `std`. `pool-loom/`
  builds these files by `#[path]` over its own `sync.rs` on loom's types: a name added to one is added to the other. No `cfg(loom)`
  and no test in `src/`. `src/handle.rs` alone is not built there (a thread-local table in safe code), and takes `RefCell` and
  `thread_local!` from std.
- What the models and the tests need from inside the pool is always compiled, and hidden: `Shared::model_late_leaver`,
  `Shared::model_start_worker`, `refuse_thread_starts`, `queue`, `thread_lanes`. Nothing of snap calls them.
- **A thief never waits while it holds a claim** (R37): it makes room in its own ring first. And the owner never waits in `pop` (R36).

| File | From the source | What differs |
|---|---|---|
| `src/ring.rs` | `Ring`, `Pop` of `src/blocking/queue.rs` | new: the owner's `pop`, the batch `steal_half_into`, the safe ends `Owner` and `Stealer`. A claim is released with a CAS, not a store (R36). `grow` takes a least size, and makes the new array before it freezes the ring, not after |
| `src/lanes.rs` | `JobQueue`, `RingQueue` of `src/blocking/queue.rs` | the same; `lanes()` is no longer only for tests |
| `src/idle.rs` | `src/blocking/idle.rs` | the same |
| `src/bitmap.rs` | `Bitmap` of `src/blocking/slots.rs` | the same, and `is_set`, a read of one bit, for `sleepers.rs` |
| `src/sleepers.rs` | the wake protocol in `src/blocking/pool.rs` (`after_push`, `wake_sleeper`, `try_start_searching`, `run_batch`, `park`) | new as a type: `Sleepers`, for a fixed number of workers whose threads and queues are the caller's. No live count that changes, no shutdown bit, no keep-alive, no slots: a wake is the index of a worker, which the caller wakes. A worker that wakes without being claimed (`wake_up`) counts itself and then clears its bit, where the source's worker waits for its notification or leaves on keep-alive; it counts itself only while a sleeper is left to count, as `leave_live_count` does |
| `src/slots.rs` | `Slot` of `src/blocking/slots.rs` | `unparker` gives an `Option`, where the source has an `expect` (rule 5); the waker unparks if it is there, which it is |
| `src/blocking.rs` | `src/blocking/pool.rs` | the protocol is the same. `Arc` for `GkArc`. No `PoolHandle` and no count of handles: `Shared::start` gives the `Arc`, `Shared::producer` a lane, and whoever owns the pool shuts it down. Left out: `spin`, the stack size, the thread hooks (R40). The knob for refused thread starts and the models' two hooks are always compiled |
| `src/handle.rs` | `GkThreadPool`, `LANES` of `src/blocking/mod.rs` | `BlockingPool<J>` over a job type of the caller's, no task and no `JoinHandle` (R39). Not `Clone`, no owner flag: the drop is the shutdown. The thread's table holds lanes of any job type (`dyn Any`, found by the pool's address), and a lane is pruned when its pool is shut down, where the source asks whether a handle is left |
| `src/sync.rs` | `src/blocking/sync.rs` | it gives `CachePadded` and `Arc` too, which the source took from `crossbeam-utils` and std themselves, so that `pool-loom/` can stand in for them |

The public interface is `ring`, `Owner`, `Stealer`, `Pop`, `Sleepers`, and `BlockingPool`, `Job`, `Config`, `Stats`. The modules `blocking`,
`slots`, `lanes`, `idle`, `bitmap` and `sync` are public for the tests and the models, hidden, and no promise (R38). `tests/pool/`:
the source's tests on the public paths (`blocking.rs`: its `tests/unit/blocking.rs` and `tests/pool.rs`, with a job that reports
through a channel), and new ones for the pop, the batch and the sleepers. `pool-loom/tests/models/sleepers.rs`: a job that meets the
last worker on its way to sleep, the last searcher that finds work, two producers, and a worker that gets up by itself against a wake. `pool-loom/tests/models/blocking.rs`: the source's models of the worker
loop, unchanged but for the names; they take most of `just loom`'s minute.
