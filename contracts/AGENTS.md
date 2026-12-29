# contracts

Scope: `adaptif-gatotkaca-snap-contracts`. The root `AGENTS.md` applies as well.

- **Structs and traits only** (user decision, 2026-12-26). Enums, and the trait impls a type needs to be usable
  (`Display`, `Error`, derives), belong with their type. Executors, reactors and other behaviour belong elsewhere.
- **Standard library only**: no dependency of any kind, dev-dependencies included. `just check-contracts` enforces it.
- Do not repeat an interface that `adaptif-gatotkaca-runtime` or `adaptif-gatotkaca-threadpool-interface` already defines. This
  crate holds the seams between snap's own crates.
- Add a contract when a crate needs it, not ahead of one.
- Every public item has a doc comment saying what an implementation must guarantee.
- Layout: `src/config.rs`, `src/task.rs`; tests of the public API in `tests/`.
