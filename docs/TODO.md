# TODO

- Run `just verify` on macOS: since 0.1.0 it is only linted (`just check-cross`); waits on a machine.
- Release 0.1.1, in this order: merge to `main`; tag `v0.1.1` and push both, since the `README.md` on crates.io names the tag;
  `cargo publish --workspace`, which leaves out the shim and orders the five crates itself (`gk-snap-timer` is new there).
- A pool runtime whose system refuses a thread leaves a local task (`spawn_local`) waiting until the pool gets its next job: `spawn_mandatory` of
  `adaptif-gatotkaca-threadpool` does not tell. Read in the code, not reproduced; waits on a way to ask in that crate.
- If the blocking pool of a current-thread runtime cannot start, callers see "task was cancelled" and not the system's error (`Executor::pool`).
  Read in the code, not reproduced; waits on a decision, since `JoinError` is public and has no place for it.
