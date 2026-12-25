# io

Scope: `adaptif-gatotkaca-snap-io`. The root `AGENTS.md` applies as well.

- **Networking follows smol to the letter** (rule 12). `reactor.rs` and `source.rs` are adapted from async-io 2.7.0, `socket.rs` and
  `connect.rs` from it and from async-net 2.0.0 (`NOTICE`). The rows R1 to R13 and N1 to N14 of `PARITY.md` say what is the same. Read the
  original beside a change: `~/rust-dev/smol/async-io/src/reactor.rs`.
- **Unsafe is allowed here**, with a `// SAFETY:` comment on every block. Keep it out of `reactor.rs`: the calls that need it are in
  `source.rs`, `connect.rs`, `signals.rs` and `sys.rs`.
- One thread runs `Reactor::run`. Nothing here starts a thread.
- Lock order: the table of sources, then the state of a source. Wakers are woken, and dropped, under no lock.
- `readiness.rs` is the runtime interface's readiness on top of a source; it adds the "ready until cleared" flag and nothing else.
