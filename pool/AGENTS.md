# pool

Scope: `adaptif-gatotkaca-snap-pool`. The root `AGENTS.md` applies as well.

- The lock-free queues that snap's scheduler and blocking pool are built on. A **modified copy** of `adaptif-gatotkaca-threadpool`
  0.4.0 (`NOTICE`; local clone `~/rust-dev/adaptif-gatotkaca-threadpool`, read only), whose ring and wake protocol follow tokio's.
  Nothing uses the crate yet (`docs/QA.md`, R33).
- **Unsafe is allowed here**, with a `// SAFETY:` comment on every block. **One dependency**, `crossbeam-utils` without default
  features, for `CachePadded` and `Backoff` (user decision, R35). No other.
- The module docs of `src/ring.rs` are the specification of the ring: who writes `head`, and when a slot array may be read or freed.
  Read them before a change, and keep them true.
- **A change to `ring.rs`, `lanes.rs`, `idle.rs` or `bitmap.rs` runs `just loom` and `just miri`.** A model that fails is a finding,
  not a flake. A new operation, or a new pair of operations that can race, gets its model in `pool-loom/tests/models/`, small (one
  pair, two threads, one attempt each), and is shown to fail when the line it guards is weakened.
- **Every other module takes its atomics, `Arc`, cell, thread, parker and backoff from `src/sync.rs`**, not from `std`. `pool-loom/`
  builds these files by `#[path]` over its own `sync.rs` on loom's types: a name added to one is added to the other. No `cfg(loom)`
  and no test in `src/`.
- **A thief never waits while it holds a claim** (R37): it makes room in its own ring first. And the owner never waits in `pop` (R36).

| File | From the source | What differs |
|---|---|---|
| `src/ring.rs` | `Ring`, `Pop` of `src/blocking/queue.rs` | new: the owner's `pop`, the batch `steal_half_into`, the safe ends `Owner` and `Stealer`. A claim is released with a CAS, not a store (R36). `grow` takes a least size, and makes the new array before it freezes the ring, not after |
| `src/lanes.rs` | `JobQueue`, `RingQueue` of `src/blocking/queue.rs` | the same; `lanes()` is no longer only for tests |
| `src/idle.rs` | `src/blocking/idle.rs` | the same |
| `src/bitmap.rs` | `Bitmap` of `src/blocking/slots.rs` | the same. Its `Slot` (a worker's unparker and join handles) comes with the blocking pool |
| `src/sync.rs` | `src/blocking/sync.rs` | it gives `CachePadded` too, which the source's queue took from `crossbeam-utils` itself, so that `pool-loom/` can stand in for it. `HAS_CLOCK`, the worker's thread-local and `is_finished` come with the blocking pool |

The public interface is `ring`, `Owner`, `Stealer`, `Pop`. The modules `lanes`, `idle`, `bitmap` and `sync` are public for the tests
and the models, hidden, and no promise (R38). `tests/pool/`: the source's unit tests on the public paths, and new ones for the pop
and the batch.
