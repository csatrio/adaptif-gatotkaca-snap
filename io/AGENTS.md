# io

Scope: `adaptif-gatotkaca-snap-io`. The root `AGENTS.md` applies as well.

- **Networking follows smol to the letter** (rule 12). `reactor.rs` and `source.rs` are adapted from async-io 2.7.0, `socket.rs` and
  `connect.rs` from it and from async-net 2.0.0 (`NOTICE`). The rows R1 to R13 and N1 to N14 of `PARITY.md` say what is the same. Read the
  original beside a change: `~/rust-dev/smol/async-io/src/reactor.rs`. What a socket does is smol's; who polls is not (user,
  2026-12-26): there is a reactor for each worker, and a source joins one at its first wait (`docs/QA.md`, R49 to R51).
- **Unsafe is allowed here**, with a `// SAFETY:` comment on every block. Keep it out of `reactor.rs` and `reactors.rs`: the calls that
  need it are in `source.rs`, `connect.rs`, `signals.rs`, `sys.rs` and `watch/nested.rs`.
- **A reactor has one thread**, which sleeps in it (`Reactors::sleep`) and is woken through it (`Reactors::wake`). Whoever holds the
  `Turn` of a reactor polls it: its own thread, which holds it while it sleeps, or the thread that watches it while its own is busy,
  which takes it with `try_lock` and never waits with it. Nothing here starts a thread.
- **The word `sleeper`** of a reactor (awake, in the poller, woken) is the whole wake protocol: read the head of `reactor.rs` before a
  change there. Whoever wakes makes its reason visible first; the thread looks at its reasons after every return from `sleep`.
- **`watch.rs` has a file for each way** to look at a busy reactor: `watch/nested.rs` (epoll, kqueue), `watch/sentry.rs` (Windows, and
  with `--cfg snap_sentry` anywhere, which is how its tests run here). Both have the same items; neither is mentioned in the other.
  What they arm for a reactor they arm under its turn, and only while its `busy` flag is set; its thread disarms under the turn.
- Lock order: the state of a source, then the table of sources of a reactor. A round takes the sources out of the table before it locks
  one. The lock of the timers is the innermost. Wakers are woken, and dropped, under none of them; the turn is still held then, as in
  smol.
- `readiness.rs` is the runtime interface's readiness on top of a source; it adds the "ready until cleared" flag and nothing else.
