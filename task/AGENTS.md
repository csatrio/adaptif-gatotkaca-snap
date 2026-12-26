# task

Scope: `adaptif-gatotkaca-snap-task`. The root `AGENTS.md` applies as well.

- One allocation holds a future, its state and its output. Adapted from `async-task` 4.8.0 (`NOTICE`); the rows K1 to K10 of
  `PARITY.md` say what is the same and what differs.
- **Unsafe is allowed here**, with a `// SAFETY:` comment on every block. No dependency but `contracts`.
- **The state machine is compiled once**: `raw.rs` is not generic. Only the four functions of the vtable are compiled per
  future. Keep it so, it is what keeps users' builds short.
- The state word and its flags are documented in `raw.rs`. A change to a transition needs a test that reaches it, and
  `just miri`.
- `Slot` (`src/raw.rs`) holds one `Runnable` in an `AtomicPtr`: the task a worker runs next, which a shutdown on another thread
  takes away (`docs/QA.md`, R47). Not from `async-task`.
- `src/raw.rs`: state, wakers, running, cancelling. `src/cell.rs`: the generic part. `src/handle.rs`: `JoinHandle`,
  `AbortHandle`. `src/local.rs`: futures that stay on one thread. `tests/`: ported from `async-task`, on std only.
