# TODO

- Run the tests on Windows and Linux; so far they are only compiled there (`just check-cross`): waits on a machine.
- Run the tests on Linux in particular: nested epoll, the timerfd of the dead man's switch and of a watched reactor's first timer
  (`io/src/watch/nested.rs`) have never run. FreeBSD and the other BSDs take `polling`'s kqueue timer, in whole milliseconds.
- Windows runs the sentry (`io/src/watch/sentry.rs`), which is tested here only through `--cfg snap_sentry` on macOS:
  `RUSTFLAGS="--cfg snap_sentry" cargo test --target-dir target/sentry`.
- Phase 5 of the plan `reactor-scheduler`: a socket moves to the reactor of the worker that waits for it when nobody else waits.
- A timer of a sleeping worker is as late as the system's wait with a time limit, up to 0.5 ms on macOS (`docs/GOTCHAS.md`). The
  kernel's timer with `NOTE_CRITICAL`, which the watch uses, is on time; to sleep by it costs a system call whenever the first timer
  changed.
- A worker that is woken through its poller pays 1.8 µs more than one that was parked (`docs/QA.md`, R55).
- **Phase 4 (a reactor for each worker) is not finished.** Open bug: a read wait that is never woken, once in about forty runs
  of the largest test binary of `gatotkaca-web` (`docs/GOTCHAS.md`; the handover is `temporary_planning/reactor-scheduler-phase4-handover.md`).
- Phase 4, speed with eight workers against the commit before it (`just bench`): a TCP round trip 13.7 µs for 12.5 when two workers
  share the connection, 64 connections 6.15 µs for 5.39, a round trip beside a computing task 15.4 for 13.0, a blocking call 4.65
  for 2.3 to 4.6, the 99th percentile of 10,000 timers 0.5 ms for 25 µs. Not accepted by the user yet.
- Phase 4: `just test-web` passed 10 of 10 and 9 of 10 runs, `just test-web-direct` 2 of 3, on the last state of the code.
- The reviews of phase 4 (code reviewer, code simplifier) and its commit are pending.
