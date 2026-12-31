# PARITY: who drives the timers

The wheel itself is that of `adaptif-gatotkaca-timers`: how it differs from tokio's, from Monoio's and from the one that was here until 2026-12-31 is in
`docs/PARITY.md` of its repository. Left here is what drives it, against the time driver of monoio-gatotkaca (read on 2026-12-29 at 5d471bf). The
ids are those of the table that was here before.

| Id | What the original does | Decision | Evidence |
|---|---|---|---|
| W11 | A timer that is polled on another runtime moves to the wheel of that; on a thread without one it stays, and wakes the wheel's runtime | same for local timers, between threads; on a thread that drives none it moves to the global wheel. A global one stays | `it_follows_the_task_to_another_thread`, `on_a_thread_that_does_not_poll_it_is_a_global_one`, `none_is_lost_between_threads` |
| W12 | An earlier timer set on another thread wakes the runtime of the wheel | change: the waker given to `poll_timers` is woken for each new first timer. That of the timer thread ends its wait in mio; that of a local wheel tells the timer threads that look after it | `it_hears_of_every_first_timer`, `it_hears_of_an_earlier_local_timer_while_it_waits_for_a_later_one` |
| W13 | When the driver goes, every waiting task is woken; its timers stay linked until they go or move | same, also for a thread that stops polling, blocks in place or ends; one waker that panics does not keep the others from it | `stop_wakes_who_waits_and_ends_the_thread`, `a_thread_that_stops_polling_wakes_who_waits_for_its_timers`, `a_thread_that_ends_with_a_leaked_guard_wakes_who_waits_for_its_timers` |
| W14 | To poll or set a timer of a runtime that is gone panics | change: polling gives `TimerError::Stopped`, as snap's reactor does; setting is allowed | `stop_wakes_who_waits_and_ends_the_thread` |
| W16 | The driver wraps the parker, and reads a clock that tests can pause | change: `local` tells the thread how long it may wait and is called after its polls; `TimerThread` is a thread that waits in mio's poll, and steps in for threads that do not come back (`src/watch.rs`), as another worker does in tokio | `tests/timer/local.rs`, `tests/timer/global.rs` |
