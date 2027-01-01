# contracts

Scope: `gatotkaca-snap-contracts`. The root `AGENTS.md` applies as well.

- **Structs and traits only** (user decision, 2026-12-26). Enums, and the trait impls a type needs to be usable
  (`Display`, `Error`, derives), belong with their type. Executors, reactors and other behaviour belong elsewhere.
- **Standard library only**: no dependency of any kind, dev-dependencies included. `just check-contracts` enforces it.
- Do not repeat an interface that `adaptif-gatotkaca-runtime` or `adaptif-gatotkaca-threadpool-interface` already defines. This
  crate holds the seams between snap's own crates.
- Add a contract when a crate needs it, not ahead of one.
- Every public item has a doc comment saying what an implementation must guarantee.
- Layout: one directory for each module, `src/config/`, `src/error/`, `src/socket/`, `src/task/`. Its `mod.rs` says what it is about and names what is public; each
  file beside it holds one part and is private. Tests of the public API in `tests/`.
- An error of snap's own is a variant of `error::SnapError`, and turns into an `io::Error` without `io::Error::new` or `other`, which allocate. A new one gets
  its kind in the test `tests/error.rs`; a number of the system also gets a line in `gatotkaca-snap-core/tests/reactor/errors.rs`.
- A socket option is a line in the table of its file (`socket/general.rs`, `ip.rs`, `tcp.rs`, `udp.rs`, `unix.rs`), named as in
  `adaptif-gatotkaca-iouring`, which has the same list. It is data only: its number and the call that sets it are in `gatotkaca-snap-core/src/options.rs`, whose `match`
  does not compile while one is missing.
