# task

Scope: `gatotkaca-snap-task`. The root `AGENTS.md` applies as well.

- One allocation holds a future, its state and its output. Adapted from `async-task` 4.8.0 (`NOTICE`); the rows K1 to K10 of
  `PARITY.md` say what is the same and what differs.
- **Unsafe is allowed here**, with a `// SAFETY:` comment on every block. No dependency but `contracts`.
- **The state machine is compiled once**: `raw.rs` is not generic. Only the four functions of the vtable are compiled per
  future. Keep it so, it is what keeps users' builds short.
- The state word and its flags are documented in `raw.rs`. A change to a transition needs a test that reaches it,
  `just miri`, and `just loom`: a model in `loom-models/task/src/models/` for a new pair of operations that can race.
- **Shared state goes through `sync.rs`**: `Arc`, the atomics and `UnsafeCell` are named there, and never taken from std in another
  file. The models compile these files with loom's in their place (`docs/QA.md`, R117). What `UnsafeCell::access` gives is held for
  as long as the value is used: in a model, two at a time are a failure.
- `src/api.rs`: `Schedule`, and the three ways to make a task. `src/raw.rs`: state, wakers, running, cancelling. `src/cell.rs`: the generic part. `src/handle.rs`: `JoinHandle`,
  `AbortHandle`. `src/local.rs`: futures that stay on one thread. `tests/`: ported from `async-task`, on std only.
