# TODO

- Decide: a worker that waits in `block_in_place` for a task, and whose successor the system refuses, waits for ever if there is no other worker, as the task waits for it. R97 cancels
  such a task; `a_worker_whose_successor_is_refused_goes_on_after_block_in_place` has it wait. Reproduced by the ignored test
  `a_wait_in_place_for_a_task_ends_when_the_successor_is_refused`.
- Release 0.2.0, in this order: tag `adaptif-gatotkaca-tokio-shim` `v2.1.0` (its branch `hunt-fixes`) and push it; name that tag instead of the folder in `Cargo.toml` and
  `web-tests/salvo/Cargo.toml`, and run the recipes of the shim again; merge to `main`; tag `v0.2.0` and push both, since the `README.md` on crates.io names the tag; `cargo publish --workspace`, which
  leaves out the shim and orders the five crates itself (`gk-snap-timer` is new there), at once, since the shim of that tag takes snap 0.2.0 from crates.io; then
  build the examples of the `README.md` from outside, with the tag. Waits on the user.
