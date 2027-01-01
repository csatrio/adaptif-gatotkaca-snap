# TODO

- The checkout of `~/rust-dev/gatotkaca-web` is on the local branch `tests-own-workspace-snap-0.2.2` at 6e73007, while the baseline is of `origin/main` 0c67f7e: `just test-web` stops
  before it tests on the branch. Check out `main`, or point `GATOTKACA_WEB` at a clone of it (2027-01-01: it passed on 0c67f7e that way). A baseline for 6e73007 cannot be recorded:
  its `Cargo.lock` names the old snap crates, deleted from crates.io.
- What `just loom` does not model (`docs/QA.md`, R117, R118), and so still rests on reading and on `just stress`: `Reactor::run` and the turn that a `Parker` gives up for hogging, both
  of which rest on time, as does a shutdown whose limit passes while tasks still run; signals; the module `timer`, whose protocol in `watch.rs` has its other half in the wheel of
  `adaptif-gatotkaca-timers`; of the executor, `stand_in` and what `refuse_stranded` reads from the real pool (the models have a pool of their own, with one model of a refused
  thread), and everything above it: `src/net/`, `fs.rs`, `timers.rs`, `runtime.rs`. Changes that the models do not see: the wake-up of those who still wait when `Source::deliver`
  cannot ask again, and a waker woken under the lock of the sources, which need no race; in `queues.rs`, the second look of `notify` under the lock and the order in which
  `reschedule` queues a task, which change how many threads wake and who runs first, and nothing that a model asserts.
- Seen with the models, and no bug: in `Header::register` of `gatotkaca-snap-core/src/task/raw.rs` the look for a notification that came meanwhile can be left out without a model
  failing, since `poll_join` looks at the state again after it. And `poll_join` may close a completed task with `fetch_or`: nobody else closes one.
