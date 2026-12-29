# timer

Scope: `gk-snap-timer`. The root `AGENTS.md` applies as well.

- The timer wheel of monoio-gatotkaca, which is tokio's, for a runtime whose tasks and whose poller change threads (`NOTICE`). `PARITY.md`
  says what is the same and what differs. No dependency, and nothing of snap: the user of the wheel brings the clock and does the waiting.
- **Unsafe is allowed here**, with a `// SAFETY:` comment on every block. The lists hold bare pointers into the timers.
- **Everything in an entry is written under the lock of the wheel**, and no waker is woken or dropped under it. The rules are at the top of
  `src/entry.rs`; a change there needs `just miri`.
- `src/list.rs`: the linked list. `src/level.rs`, `src/wheel.rs`: ticks and slots, without a clock. `src/entry.rs`: the state of a timer.
  `src/driver.rs`: `TimerWheel`, the lock and the clock. `src/timer.rs`: `Timer`, the owner's side.
- `tests/wheel.rs` compares random operations with a plain map: a change to the arithmetic is judged by it.
