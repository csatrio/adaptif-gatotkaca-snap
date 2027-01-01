# PARITY: how smol operates, and what snap does

Read from the clones in `~/rust-dev/smol` on 2026-12-26: smol 2.0.2, async-executor 1.14.1, async-task 4.8.0, async-io 2.7.0,
blocking 1.7.0, async-net 2.0.0, async-fs 2.3.0, async-signal 0.2.15, async-process 2.6.0, async-lock 3.5.0,
async-channel 2.5.0. Learned by reading; nothing was run.

**Decision**: `same`, `change` (with the reason) or `drop`. **Status**: every row is `open` until its phase; then `ported`, and
`verified` once a test is named as evidence.

## In short

smol is a set of independent, process-wide parts, not one runtime object. There is no single background thread: an I/O thread, an
executor thread, blocking threads and sometimes a process thread each start on first use, and none is ever told to stop. Any
thread inside `block_on` also drives I/O. In snap, too, whoever waits drives I/O and signals, and one admin thread steps in when
all are busy. Tasks run on one pool and blocking calls on a second pool of the same type, all owned by a runtime that can be shut down.

## Threads

| Id | How smol does it | Source | Decision for snap |
|---|---|---|---|
| T1 | Thread `async-io` starts with the first use of the reactor and runs forever. It is a fallback: it polls I/O only if nobody else has since it last looked. While any `block_on` is active it sleeps between checks, 50 µs growing to 10 ms | `async-io/src/driver.rs` `main_loop` | same (user, 2026-12-26): `snap-admin` is the fallback, and polls only if nobody else has. Two differences. It starts with the runtime, so that a refused thread is an error there. And it sleeps at most 1 ms between checks, not 10: smol wakes another thread for every task it finds, which then polls; snap does not (E6), so the fallback has to notice sooner. **verified**: `gatotkaca-snap-core/tests/reactor/driver.rs` `the_thread_of_the_reactor_steps_in_when_the_others_are_busy`, `the_reactor_stops_while_other_threads_poll_it`, on macOS and Linux |
| T2 | Thread `smol-1` starts with the first `smol::spawn` and runs the global executor. `SMOL_THREADS` sets the number, 1 by default | `smol/src/spawn.rs` | same (user, 2026-12-26), but for the number: the workers start with the first task, one for each CPU by default (user, 2026-12-26: a task that blocks the only one would stop everything), and `RuntimeConfig::worker_threads` sets another. Each polls the reactor while it has no task, and runs the tasks whose events it saw. They are long jobs of the task pool. **verified**: `there_is_a_worker_for_each_cpu_by_default_and_they_start_with_the_first_task`, `never_more_polls_at_once_than_workers`, on macOS and Linux |
| T3 | Threads `blocking-N` start on demand, up to 500 (`BLOCKING_MAX_THREADS`, 1 to 10000), and exit after 500 ms idle | `blocking/src/lib.rs` | change: a `GkThreadPool` of its own, 512 threads by default, exit after 10 s idle. **verified**: `tasks_run_while_every_blocking_thread_waits_for_one`, on macOS and Linux |
| T4 | Thread `async-process` starts only if a child process exists and no task runs `driver()`. `smol::spawn`'s executor runs it, so it is normally absent | `async-process/src/lib.rs` | drop: no process support (confirmed by the user, 2026-12-26) |
| T5 | A thread in `block_on` polls the reactor itself while it waits. After 500 µs without its own wake-up it stops, wakes `async-io` and parks | `driver.rs` `block_on` | same (user, 2026-12-26), the 500 µs too. Also for the workers and the threads of local tasks. Its own timers it fires also while it is parked (R9). **verified**: `gatotkaca-snap-core/tests/reactor/driver.rs` `a_waiting_thread_fires_its_timers_itself`, `a_wake_up_ends_the_wait_wherever_the_thread_waits`, `threads_that_take_turns_lose_no_timer`, on macOS and Linux |
| T6 | Nothing shuts down. Reactor, global executor and blocking pool are statics; tasks of the global executor are not dropped at exit | `reactor.rs`, `spawn.rs` | change: graceful, then forced shutdown, as the interface requires. **verified**: `shutdown_is_clean_when_the_tasks_flush`, `shutdown_aborts_what_is_stuck_and_drops_every_future`, on macOS and Linux |
| T7 | One reactor and one blocking pool per process | same | change: one of each per runtime. **verified**: `gatotkaca-snap-core/tests/signals/unix.rs`: many reactors in one process, on macOS and Linux |

## Executor (`async-executor`)

| Id | How smol does it | Source | Decision for snap |
|---|---|---|---|
| E1 | The executor has no threads. It runs while some thread polls `run`, `tick` or `try_tick` | `Executor::run` | change: pool threads run tasks. Current-thread mode keeps the smol shape inside `block_on`. **verified**: `a_current_thread_runtime_runs_tasks_only_in_block_on`, on macOS and Linux |
| E2 | One unbounded global queue. Every wake pushes to it, also from a worker | `Executor::schedule` | change: a wake on a worker goes to that worker's lane (E3), or, from a running task, next on its thread (E6). The shared queue, a `VecDeque` behind a lock, takes what comes from other threads and what a full lane does not hold. **verified**: `tasks_start_in_the_order_they_were_spawned`, on macOS and Linux |
| E3 | Each runner also has a local queue of 512, and steals half of another queue when it runs dry | `Runner::runnable`, `steal` | same: a lane of 512 for each worker, and half is stolen. A lane is a `VecDeque` behind a lock of its own, which only a thief ever contends for; smol's is lock-free. **verified**: `a_task_may_spawn_more_than_its_lane_holds`, on macOS and Linux |
| E4 | Fairness: every 64 tasks a runner takes from the global queue | `Runner::runnable` | same, every 64 tasks. **verified**: `two_tasks_that_keep_waking_each_other_let_the_queue_run`, on macOS and Linux |
| E5 | After 200 tasks a runner yields once, so the future passed to `run` gets polled | `State::run` | same: after 200 tasks a worker looks for events. In current-thread mode after 61, as in tokio |
| E6 | At most one sleeping runner is notified at a time; one that finds work notifies the next | `State::notify`, `Ticker` | change: the protocol of `adaptif-gatotkaca-threadpool`, which is tokio's: nobody is woken while a worker searches, and the last one to find something wakes the next only if there is more. It makes a round trip over TCP a quarter shorter with 8 workers. A task woken by a running one waits for the end of that poll and is next on its thread, at most three in a row and on one budget, as in tokio (user, 2026-12-26). **verified**: `a_task_woken_by_a_task_runs_next_on_its_thread`, `of_two_tasks_woken_in_one_poll_the_first_goes_to_another_thread`, `two_tasks_that_keep_waking_each_other_let_the_queue_run`, `a_woken_task_runs_on_the_budget_that_its_waker_left`, on macOS and Linux |
| E7 | No cooperative budget. A task that is always ready holds its thread | no budget in the crate | change: 128 units per poll, for the future of `block_on` too. **verified**: `a_busy_task_lets_others_run_when_its_budget_is_used_up`, on macOS and Linux |
| E8 | Dropping the executor wakes every task and empties the queue, so their futures are dropped | `Drop for Executor` | same, as the forced part of shutdown. **verified**: `shutdown_aborts_what_is_stuck_and_drops_every_future`, on macOS and Linux |
| E9 | `LocalExecutor` runs `!Send` futures on the thread that owns it | `LocalExecutor` | change: the interface wants numbered local threads. Current-thread mode keeps the smol shape. **verified**: `pinned_tasks_stay_on_the_thread_of_their_index`, on macOS and Linux |
| E10 | The global executor's threads catch panics and carry on | `spawn.rs` | same: caught per task. **verified**: `a_panic_is_the_output`, on macOS and Linux |
| E11 | One thread runs many tasks at once: a task that waits gives the thread back until it is woken | `State::run`, `RawTask::run` | same (user, 2026-12-26). Tested with one task thread and many waiting tasks. **verified**: `one_thread_runs_ten_thousand_tasks_that_wait_at_once`, on macOS and Linux |

## Tasks (`async-task`)

| Id | How smol does it | Source | Decision for snap |
|---|---|---|---|
| K1 | One allocation holds the state, schedule function, and future or output, managed by hand-written unsafe code | `raw.rs` | same (user, 2026-12-26): `raw.rs` adapted in an unsafe module of its own, `gatotkaca-snap-core/src/task/`, on std alone. The state machine is compiled once instead of once per future, for compile time. **ported** |
| K2 | **Dropping a `Task` cancels it**; `detach()` lets it run | `Drop for Task` | **change**: dropping the handle detaches, as the interface and tokio require. **verified**: `dropping_the_handle_lets_the_task_run_on`, on macOS and Linux |
| K3 | Cancelling an idle task schedules it once more, so the executor drops the future, not the caller | `set_canceled` | same. **verified**: `aborting_an_idle_task_schedules_it_once_more`, on macOS and Linux |
| K4 | Cancelling a running task takes effect when its poll returns, and an output of that poll is dropped | `RawTask::run` | change: that output is kept, as tokio does. **verified**: `an_abort_during_the_poll_takes_effect_after_it`, `an_output_made_while_being_aborted_is_kept`, on macOS and Linux |
| K5 | `cancel().await` waits until the future is dropped, and gives the output if it had finished | `Task::cancel` | change: `abort()`, then await the handle. **verified**: `aborting_a_scheduled_task_drops_the_future_when_it_runs`, on macOS and Linux |
| K6 | Awaiting a cancelled task panics; `fallible()` gives `None` instead | `Future for Task` | change: `JoinError`, cancelled. **verified**: `dropping_the_runnable_cancels_the_task`, on macOS and Linux |
| K7 | A panic in a task resumes in whoever awaits it | `propagate_panic(true)` | change: `JoinError` with the payload. **verified**: `a_panic_is_the_output`, on macOS and Linux |
| K8 | A task woken while running is scheduled again after the poll. Several wakes make one run | `state.rs` | same. **verified**: `wakes_before_the_poll_make_one_runnable`, on macOS and Linux |
| K9 | A `!Send` task panics if it is polled or dropped on another thread than its own | `runnable.rs` `Checked` | same, as the safety net behind the local threads. **verified**: `a_local_future_is_not_touched_by_another_thread`, on macOS and Linux |
| K10 | Tasks can carry metadata, build without std, and use `portable-atomic` | `runnable.rs`, `header.rs` | drop: nothing here needs them |
| K11 | A panic while a cancelled future is dropped is that of the thread that drops it | `RawTask::run` | change: it is contained, and the task counts as cancelled. tokio reports it as a panic of the task. **verified**: `a_panic_in_the_destructor_changes_nothing`, on macOS and Linux |

## `block_on`

| Id | How smol does it | Source | Decision for snap |
|---|---|---|---|
| B1 | Parks the thread on a parker cached per thread | `driver.rs` | same, with `thread::park`. **verified**: `block_on_gives_the_output_and_waits_for_wakes`, on macOS and Linux |
| B2 | Nested `block_on` is allowed, also inside a task; it makes a new parker | `driver.rs` | change: panics on a worker, as the interface asks, except in `block_in_place`. On a current-thread runtime the nested one runs the tasks: `a_task_of_a_current_thread_runtime_waits_in_place_for_another`, on Linux. **verified**: `block_on_panics_on_a_worker_and_not_in_place`, on macOS and Linux |

## Reactor and timers (`async-io`)

**Networking follows smol to the letter, without its bugs** (user, 2026-12-26). This covers R1 to R8, R11 and N1 to N13. The runtime interface sits on top
without changing what is underneath: it asks that a source stays ready until the caller clears it, which is one flag per direction above
smol's futures. Which thread polls is in T1 and T5.

| Id | How smol does it | Source | Decision for snap |
|---|---|---|---|
| R1 | Built on `polling`, in one-shot mode. Sources are added with no interest; waiting turns it on | `Registration::add` | change: built on `mio` (user, 2026-12-29), which is edge-triggered and has no empty interest. Each wait that begins registers the source again, and the poller answers with the state of the moment, as in one-shot mode. A source is added as readable, and a direction is not turned off after its event: a change that nobody waits for costs a round and wakes nobody. **verified**: `gatotkaca-snap-core/tests/reactor/readiness.rs` `clearing_loses_nothing_while_data_is_left`, `a_source_that_is_ready_already_completes_the_first_wait`, on Linux |
| R2 | After an event, interest is re-armed for the direction that still has waiters | `ReactorLock::react` | same. **verified**: `gatotkaca-snap-core/tests/reactor/net.rs` `tcp_duplex`, on macOS and Linux |
| R3 | Poll rounds are numbered, and a waiter accepts only events from a newer round | `Source::poll_ready` | same. The interface's ready flag sits above it. **verified**: `gatotkaca-snap-core/tests/reactor/readiness.rs`, on macOS and Linux |
| R4 | `poll_readable` keeps the last waker per direction and wakes the one it replaces. The `readable()` futures keep any number | `Direction` | same, both. **verified**: `gatotkaca-snap-core/tests/reactor/net.rs` `poll_readable_keeps_the_last_waker_and_wakes_the_one_before`, `several_tasks_may_wait_for_one_direction`, on macOS and Linux |
| R5 | `Async::new` sets the source non-blocking. An operation is tried first and waits only on `WouldBlock` | `Async::read_with` | same |
| R6 | After one wake-up the operation is retried without checking readiness again | `optimistic` | same |
| R7 | Dropping an `Async` deregisters first, then closes | `Drop for Async` | same. **verified**: `gatotkaca-snap-core/tests/reactor/net.rs` `closed_sockets_leave_nothing_behind`, on macOS and Linux |
| R8 | Source keys come from a slab and are reused | `Reactor::insert_io` | same, with a small slab of our own instead of the crate. A late event for an old key is a spurious wake-up, and the retry in R5 absorbs it |
| R9 | Timers sit in a `BTreeMap` by instant and id. Changes go through a queue of 1000, applied at the next poll | `Reactor::timer_ops` | **change** (user, 2026-12-29: `docs/QA.md`, R96): not in the reactor. Timer wheels of `adaptif-gatotkaca-timers` ("Who drives the timers", below), one for each thread and one on a timer thread. A timer is up to about 2 ms late, 1 ms from the wheel and on Linux and Windows 1 ms from `mio`. **verified**: `gatotkaca-snap-core/tests/timer/global.rs` `it_fires_in_order_on_its_thread_and_survives_a_waker_that_panics`, `tests/runtime/snap.rs` `timeouts_are_local_and_sleeps_are_global`, on Linux |
| R10 | Every new timer wakes the poller | `insert_timer` | change: only a new earliest one of the timer thread wakes that; a local one wakes nobody. **verified**: `gatotkaca-snap-core/tests/timer/global.rs` `it_hears_of_every_first_timer`, `gatotkaca-snap-core/tests/reactor/driver.rs` `threads_that_take_turns_lose_no_timer`, on Linux |
| R11 | A panic in a waker is caught, so the I/O thread survives | `react` | same. **verified**: the test of R9, on Linux |
| R12 | An interval first fires after one period. After a stall, missed ticks come in a burst | `Stream for Timer` | **change**: first tick at once, missed ticks skipped, as the interface requires. **verified**: `tests/runtime/interface.rs` `interval_ticks_at_period`, `interval_skips_missed_ticks`, on macOS and Linux |
| R13 | A duration too large to represent never fires | `Timer::after` | same. **verified**: `tests/runtime/snap.rs` `a_sleep_that_never_ends_waits_and_can_be_timed_out`, on macOS and Linux |
| R14 | Setting a timer to another time takes it out and puts it in again, for the same waker | `Timer::set_at` | same, only that a timer moved to a later time stays in its slot until that is due. It wakes nobody before its time. **verified**: `tests/runtime/snap.rs` `a_timer_that_is_set_to_an_earlier_time_wakes_its_task_then_and_not_before`, on macOS and Linux |

### Who drives the timers

The wheel itself is that of `adaptif-gatotkaca-timers`: how it differs from tokio's, from Monoio's and from the one that was here until 2026-12-31 is in
`docs/PARITY.md` of its repository. Here is what drives it, the module `timer` of `gatotkaca-snap-core/`, against the time driver of monoio-gatotkaca (read on 2026-12-29 at
5d471bf). The ids are those of the table of the crate that it was until 2027-01-01. The tests are in `gatotkaca-snap-core/tests/timer/`.

| Id | What the original does | Decision | Evidence |
|---|---|---|---|
| W11 | A timer that is polled on another runtime moves to the wheel of that; on a thread without one it stays, and wakes the wheel's runtime | same for local timers, between threads; on a thread that drives none it moves to the global wheel. A global one stays | `it_follows_the_task_to_another_thread`, `on_a_thread_that_does_not_poll_it_is_a_global_one`, `none_is_lost_between_threads` |
| W12 | An earlier timer set on another thread wakes the runtime of the wheel | change: the waker given to `poll_timers` is woken for each new first timer. That of the timer thread ends its wait in mio; that of a local wheel tells the timer threads that look after it | `it_hears_of_every_first_timer`, `it_hears_of_an_earlier_local_timer_while_it_waits_for_a_later_one` |
| W13 | When the driver goes, every waiting task is woken; its timers stay linked until they go or move | same, also for a thread that stops polling, blocks in place or ends; one waker that panics does not keep the others from it | `stop_wakes_who_waits_and_ends_the_thread`, `a_thread_that_stops_polling_wakes_who_waits_for_its_timers`, `a_thread_that_ends_with_a_leaked_guard_wakes_who_waits_for_its_timers` |
| W14 | To poll or set a timer of a runtime that is gone panics | change: polling gives `TimerError::Stopped`, as snap's reactor does; setting is allowed | `stop_wakes_who_waits_and_ends_the_thread` |
| W16 | The driver wraps the parker, and reads a clock that tests can pause | change: `local` tells the thread how long it may wait and is called after its polls; `TimerThread` is a thread that waits in mio's poll, and steps in for threads that do not come back (`gatotkaca-snap-core/src/timer/watch.rs`), as another worker does in tokio | `gatotkaca-snap-core/tests/timer/local.rs`, `global.rs` |

## Blocking pool (`blocking`)

| Id | How smol does it | Source | Decision for snap |
|---|---|---|---|
| P1 | One `VecDeque` and a condvar behind a mutex | `Executor` | change: `GkThreadPool`'s own queue holds blocking work beyond the limit. Tasks wait in a `VecDeque`. **verified**: `tasks_run_while_every_blocking_thread_waits_for_one`, on macOS and Linux |
| P2 | Grows when queued work exceeds five times the idle threads | `grow_pool` | change: `GkThreadPool` keeps a spare thread while below its limit |
| P3 | If the OS refuses a thread, the limit drops to the current count | `grow_pool` | change: `GkThreadPool` tries again on the next work. On the task pool, where no job ends, the tasks that wait for the thread are cancelled with the reason: `no_task_waits_for_ever_while_threads_are_refused`, on Linux |
| P4 | `Unblock` streams a blocking reader or writer through an 8 MB pipe on a pool thread | `Unblock` | drop: one pool job per operation |

## Files, network, signals, processes

| Id | How smol does it | Source | Decision for snap |
|---|---|---|---|
| F1 | Every file call is `std::fs` on the blocking pool | `async-fs` | same. **verified**: `tests/runtime/interface.rs` `on_the_pool`, on macOS and Linux |
| F2 | `File` reads ahead through `Unblock`. Written data can be lost if the file is dropped without a flush | `async-fs` `File` | change: a finished write has reached the OS. **verified**: `tests/runtime/interface.rs` `cursor_io`, on macOS and Linux |
| N1 | TCP connect is non-blocking: wait until writable, then read the socket error | `Async::<TcpStream>::connect` | same (user, 2026-12-26) on unix and Windows. Other systems, where std can only block, are gated by `cfg` and use the blocking pool. **verified**: `gatotkaca-snap-core/tests/reactor/net.rs` `tcp_connect`, `a_connect_may_be_dropped_while_it_waits`, and `smol_parity` against async-net, on macOS and Linux. On Windows run on `x86_64-pc-windows-msvc`: the same two tests of `net.rs`, and `tests/runtime/interface.rs` `connect_to_a_closed_port_is_refused`. Since 2026-12-29 a socket that has a peer right after the call, as within the machine, is not waited for (unix); the outcome is the same |
| N2 | Address literals are parsed directly; names are resolved on the blocking pool | `async-net/src/addr.rs` | same. **verified**: `tests/runtime/interface.rs` `resolve_finds_addresses`, on macOS and Linux |
| N3 | With several addresses, connect and bind try them in order and return the last error; with none, `InvalidInput` | `async-net/src/tcp.rs`, `udp.rs` | same, in the shim. The interface takes one address. **verified**: `tokio-shim/tests/shim.rs` `a_connection_carries_bytes_both_ways_and_ends`, `a_socket_says_what_it_cannot_do`, on macOS and Linux |
| N4 | Binding is std's own bind, with std's backlog, then the socket is set non-blocking and registered | `Async::<TcpListener>::bind` | same. Only when the caller sets the interface's `reuse_port` or `backlog`, which smol does not have, is the socket built by hand. **verified**: `gatotkaca-snap-core/tests/reactor/net.rs` `listening_with_options`, and `smol_parity` `binding_twice`, on macOS and Linux. So it is with `SocketOptions` (`docs/QA.md`, R101): the steps are those of std, compared in `gatotkaca-snap-core/tests/reactor/options.rs` |
| N5 | Accept is tried first, then waits; the accepted stream is set non-blocking and registered | `Async::<TcpListener>::accept` | same. **verified**: `gatotkaca-snap-core/tests/reactor/net.rs` `accept_may_be_dropped`, on macOS and Linux. On Linux and FreeBSD TCP does it in one call, `accept4` |
| N6 | A stream tries the operation, and on `WouldBlock` waits on a readiness future that it keeps, then tries again. Every clone of a stream has its own, so several can wait | `async-net` `poll_read`, `poll_write` | same. **verified**: `smol_parity` `clones_wait_on_their_own`, `writing_to_a_peer_that_is_gone`, on macOS and Linux |
| N7 | Flush calls std's flush. Close shuts down the write side at once, and its error is returned: on macOS a second close is one, where tokio hides it; on Linux it is none | `poll_flush`, `poll_close` | same, but a second close is no error (user, 2026-12-26), as in tokio, for TCP and Unix streams. **verified**: `smol_parity` `closing_and_writing_after_it`, `tests/runtime/snap.rs` `shutting_a_stream_down_twice_is_no_error`, on macOS and Linux |
| N8 | Datagram send and receive are tried first, then wait. Connecting a datagram socket is one direct call. A datagram longer than the buffer is cut on unix and an error (10040) on Windows, as in std | `Async::<UdpSocket>`, `Async::<UnixDatagram>` | same, but on Windows too it is cut, since the runtime interface asks for it (`docs/QA.md`, R61). **verified**: `gatotkaca-snap-core/tests/reactor/net.rs` `udp_send_recv`, `uds_datagrams`, on macOS and Linux; `tests/runtime/snap.rs` `a_datagram_longer_than_the_spare_capacity_is_cut_and_one_without_room_is_dropped`, on Linux and Windows |
| N9 | A Unix connect waits until writable, then asks for the peer's address to learn whether it worked. It does not ask for the socket's error. On Linux a listener with a full queue therefore shows as "not connected", and connecting to one that closes before it accepts succeeds: the first read gives "connection reset", the next one the end, and a write "broken pipe". On macOS such a connection outlives its listener (so says the comment at tokio's test) | `Async::<UnixStream>::connect` | same, both quirks kept: no error is lost, it only shows later. tokio's connect gives the error itself, so its test `epollhup` is left out of `just test-tokio` (`docs/QA.md`, R50). **verified**: `smol_parity` `unix_connects_that_fail`, on macOS and Linux; `a_unix_listener_that_closes_during_the_connect`, on Linux, not yet run on macOS. `UnixStream::connect` of the library, which is named as in std, does what std does instead (`docs/QA.md`, R101): it waits while the queue is full |
| N10 | New sockets are close-on-exec, and on macOS and most BSDs set not to raise `SIGPIPE` | `connect` | same. On Linux connected and accepted sockets are close-on-exec from their creation (`SOCK_CLOEXEC`) and non-blocking, and that is all: Linux has no `SO_NOSIGPIPE`, and std writes with `MSG_NOSIGNAL`. **verified**: `smol_parity` `the_flags_of_the_sockets`, on macOS and Linux |
| N11 | On Windows, connect marks the new socket as **inheritable by child processes**. std does the opposite | `connect`, `SetHandleInformation` | change (user, 2026-12-26): not copied. It looks like a mistake in smol, since children then hold the connection open |
| N12 | `UdpSocket::peek_from` does not wait: it returns `WouldBlock`, unlike every other call | `async-net/src/udp.rs` | drop: neither the interface nor the shim's scope has it |
| N13 | A waiting socket waits forever, since nothing shuts down (T6) | `reactor.rs` | change: after the runtime's shutdown a wait returns an error, as the interface requires. **verified**: `gatotkaca-snap-core/tests/reactor/net.rs` `stopping_ends_every_wait`, on macOS and Linux |
| S1 | `signal-hook-registry` runs a handler that writes the signal number to a socket pair. An earlier handler is still called | `async-signal/src/pipe.rs` | change: our own handler, no crate. It replaces the earlier one. **verified**: `gatotkaca-snap-core/tests/signals/unix.rs`, on macOS and Linux |
| S2 | On Windows, a console handler feeds a channel | `windows_registry` | same idea. **verified**: `gatotkaca-snap-core/tests/signals/windows.rs`, for Ctrl-C. The event of a console that closes ends the process, so no test covers it |
| C1 | Children are reaped through process handles (Windows, Linux with pidfd), else through SIGCHLD | `async-process/src/reaper` | drop: not in the interface |
| N14 | If asking the poller again fails for one source, the round ends there, and the tasks that were about to be woken are forgotten: they hang | `ReactorLock::react`, the `?` in the event loop | **change** (user, 2026-12-26): everybody is woken and the error is kept for the end of the round. Also who waits for that very source is woken, to ask again and get the error; and a wait that was refused leaves no waker behind, which would make the next one believe that the poller was asked. **verified**: `gatotkaca-snap-core/tests/reactor/readiness.rs` `whoever_still_waits_hears_that_the_poller_failed`, `net.rs` `every_wait_that_the_poller_refuses_is_an_error`, on Linux |
| N15 | A message for a Unix datagram socket that is full, sent by one that is not connected to it: the system calls the sender writable, as it has room itself, so the send is tried again at once, thousands of times a second, until the peer has room | `Async::<UnixDatagram>::send_to`, `write_with` | **change** (rule 13): after a try that failed although the socket was writable, a pause of 1 to 8 ms. Of the library, `Shared::send_message`; `Async::write_with` of `core` is as in smol. **verified**: `tests/runtime/sockets.rs` `a_message_for_a_full_peer_waits_without_trying_all_the_time`, on Linux: 13,657 polls in 150 ms without the pause |

## Locks and channels

The interface has none. Only the shim has some, and it follows **tokio's** behaviour, not smol's.

| Id | How smol does it | Source | Decision for snap |
|---|---|---|---|
| L1 | `Mutex` is fair on average: a waiter starved for 0.5 ms forces a fair turn | `async-lock/src/mutex.rs` | drop: the target needs no async mutex |
| L2 | `RwLock` prefers writers | `async-lock/src/rwlock.rs` | drop, as L1 |
| L3 | Channels have many senders and many receivers, and close when either side is gone | `async-channel` | change: tokio's `mpsc` and `oneshot`, in the shim. **verified**: `just test-tokio`, on macOS and Linux |
| L4 | tokio's, not smol's: if one waker panics when several are woken, those behind it are dropped and their tasks hang | `tokio/src/util/wake_list.rs` | **change**: everybody is woken, and the panic stays there, as in R11. **verified**: `tokio-shim/tests/shim.rs` `a_waker_that_panics_keeps_nobody_from_being_woken`, on Linux |

## Rows that change what a smol user would see

K2 (drop detaches), K6 and K7 (errors, not panics), B2 (no nested `block_on` on a worker), R12 (interval ticks), S1 (signal handlers
replaced), E6 (a woken task waits for the poll that woke it) and N7 (closing twice). The interface requires all of them except S1, which is
our choice to save a crate, and E6 and N7, which the user decided.
