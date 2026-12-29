# PARITY: the timer wheel of monoio-gatotkaca, and this one

Read on 2026-12-29 from `monoio/src/time/driver/` of monoio-gatotkaca at 5d471bf. **Run beside it** the same day: its files, with stand-ins
for the runtime around them, and this crate got the same random operations, 400 runs of 4000 steps with 40 timers. With timers up to
2^30 ms away (12 days) both fired the same timers in the same order, with the same states. With some beyond 2^36 ms all runs came to W9.

Decision: `same`, `change` or `drop`. Every choice is the porter's, but where a rule of `AGENTS.md` is named. Evidence: tests of
`tests/`; "beside" is the run above.

| Id | What the original does | Decision | Evidence |
|---|---|---|---|
| W1 | Six levels of 64 slots, the lowest of 1 ms, about 2.2 years in all; a slot of a higher level moves down when it is due | same | beside; `fires_at_its_time_on_every_level` |
| W2 | A deadline is rounded up to a millisecond, the time that has been reached is rounded down: never early | same | `a_started_millisecond_counts_as_a_whole_one` |
| W3 | Timers of one pass fire in the order of their milliseconds; within one, mostly in the order they were filed | same | beside |
| W4 | A deadline that has passed fires when it is set, and wakes the task that polled last | same | beside; `reset_moves_it_for_the_same_waker` |
| W5 | To move a timer to a later time is a store; the wheel files it anew when it comes to the old slot | same | beside |
| W6 | A disarmed timer stays in its slot. If it is not set again in time it leaves without waking anybody | same | beside; `a_disarmed_timer_leaves_in_silence` |
| W7 | One timer fires for each time the lock is taken, and is woken after: a waker may drop, set or disarm the next ones | same | `a_waker_may_drop_disarm_and_set_timers`, `timers_that_fire_together_can_drop_each_other` |
| W8 | A bound for the next expiration is kept beside the lock: nothing is locked while nothing is due | same, but `SeqCst`: whoever polls snap's reactor writes a flag before it reads the bound, and that order has to hold | `whoever_waits_hears_of_every_first_timer` |
| W9 | **Bug.** A timer about a whole round (2.2 years) away can fall into the top level's slot of this moment, and is taken for the first. Timers of the other slots, 12 days away and more, are passed over: they do not fire in time, and one that is dropped then stays linked, which is a use after free | fixed (rule 13), as tokio 1.55 has done | `one_a_whole_round_away_does_not_hold_up_the_others`; seen in the original: it aborts |
| W10 | The owner works without the lock while its wheel runs on the same thread | change: always under the lock. A timer may be dropped or disarmed on any thread, and the global wheel is everybody's | `timers_change_threads_while_others_fire`, Miri |
| W11 | A timer that is polled on another runtime moves to the wheel of that; on a thread without one it stays, and wakes the wheel's runtime | same for local timers, between threads; on a thread that drives none it moves to the global wheel. A global one stays | `it_follows_the_task_to_another_thread`, `on_a_thread_that_does_not_poll_it_is_a_global_one`, `none_is_lost_between_threads` |
| W12 | An earlier timer set on another thread wakes the runtime of the wheel | change: `notify`, given to `TimerWheel::new`, is called for each new first timer, from any thread | `only_a_new_first_timer_notifies` |
| W13 | When the driver goes, every waiting task is woken; its timers stay linked until they go or move | same, also for a thread that stops polling or blocks in place; one waker that panics does not keep the others from it | `stop_wakes_all_and_leaves_what_has_fired`, `a_thread_that_stops_polling_wakes_who_waits_for_its_timers` |
| W14 | To poll or set a timer of a runtime that is gone panics | change: polling gives `Stopped`, as snap's reactor does; setting is allowed | the same |
| W15 | `Deadline` and `Sleep` are two types over one entry | change: `Timer` is both | |
| W16 | The driver wraps the parker, and reads a clock that tests can pause | change: `local` tells the thread how long it may wait and is called after its polls; `GlobalTimer` is a thread that waits in mio's poll, and steps in for threads that do not come back (`src/watch.rs`), as another worker does in tokio. `TimerWheel` alone leaves the clock to the caller | `timer/tests/local.rs`, `timer/tests/global.rs` |
| W17 | A coarse clock for each thread saves reading the clock (`recent`, `new_coarse`, `reset_coarse`) | drop: it rests on one runtime for each thread. The caller may pass an older instant | |
| W18 | The wait is computed from the time rounded down, so up to 1 ms longer than needed | change: `next_wake` gives the exact instant | |
| W19 | A spin lock | change: std's `Mutex`. A thread that holds it may lose its processor, on a desktop with other work | |
| W20 | Models under loom, tests over threads and of the list | change: no dependency for tests; a comparison with a map, threads, and Miri over 8 schedules | `does_what_a_plain_map_does` |
