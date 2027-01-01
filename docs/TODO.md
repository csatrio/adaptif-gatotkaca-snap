# TODO

- `whoever_binds_sets_them_before` (`gatotkaca-snap-io/tests/reactor/options.rs`) failed with "Address already in use" in 1 of 122 runs of `just stress` on 2026-12-31. By reading: it binds a free
  port of IPv6, and expects the same port of IPv4 to be free, which another process may have. The test has to try again with another port.
- The baseline of `just test-web` is of `gatotkaca-web` 0c67f7e, and that repository is at 6e73007: run `just web-baseline normal` and `just web-baseline long`. Until then the recipes
  stop before they test; on 2026-12-31 they were run against a clone at 0c67f7e (`GATOTKACA_WEB`).
- What `just loom` does not model (`docs/QA.md`, R117), and so still rests on reading and on `just stress`: `Reactor::run` and the turn that a `Parker` gives up for hogging, both
  of which rest on time; signals; the module `timer`, whose protocol in `watch.rs` has its other half in the wheel of `adaptif-gatotkaca-timers`; and the library (`src/executor.rs`,
  `queues.rs`). Two changes that the models do not see, since they need no race: the wake-up of those who still wait when `Source::deliver` cannot ask again, and a waker woken
  under the lock of the sources.
- Seen with the models, and no bug: in `Header::register` of `gatotkaca-snap-task/src/raw.rs` the look for a notification that came meanwhile can be left out without a model
  failing, since `poll_join` looks at the state again after it. And `poll_join` may close a completed task with `fetch_or`: nobody else closes one.
