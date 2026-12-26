# PARITY: how smol operates, and what snap does

Read from the clones in `~/rust-dev/smol` on 2026-12-26: smol 2.0.2, async-executor 1.14.1, async-task 4.8.0, async-io 2.7.0,
blocking 1.7.0, async-net 2.0.0, async-fs 2.3.0, async-signal 0.2.15, async-process 2.6.0, async-lock 3.5.0,
async-channel 2.5.0. Learned by reading; nothing was run.

**Decision**: `same`, `change` (with the reason) or `drop`. **Status**: every row is `open` until its phase; then `ported`, and
`verified` once a test is named as evidence.

## In short

smol is a set of independent, process-wide parts, not one runtime object. There is no single background thread: an I/O thread, an
executor thread, blocking threads and sometimes a process thread each start on first use, and none is ever told to stop. Any
thread inside `block_on` also drives I/O. In snap tasks run on worker threads that steal from each other and blocking calls on a pool,
all owned by a runtime that can be shut down. What a socket and a timer do is smol's; who polls is not (user, 2026-12-26): each worker
has a reactor of its own and sleeps in its poller, a socket joins the reactor of the worker that first waits for it, and no thread
polls for the others.

## Threads

| Id | How smol does it | Source | Decision for snap |
|---|---|---|---|
| T1 | Thread `async-io` starts with the first use of the reactor and runs forever. It is a fallback: it polls I/O only if nobody else has since it last looked. While any `block_on` is active it sleeps between checks, 50 µs growing to 10 ms | `async-io/src/driver.rs` `main_loop` | change (user, 2026-12-26; it was `same` until each worker had a reactor): there is no such thread. Every worker polls a reactor of its own while it sleeps (T5), so no thread has to poll for the others, and none ticks while the runtime is idle. What the fallback was for, a thread that computes and does not look, is done by the watch: after 500 µs another worker is told by the kernel and looks in its place, on Windows by a sentry that ticks meanwhile (`docs/QA.md`, R50, R52, R53). smol's own test for "nobody polls", the round counter that has not moved, is the sentry's. **verified**: `io/tests/reactor/driver.rs` `the_sockets_of_a_busy_reactor_are_served_by_another_thread`, `the_timers_of_a_busy_reactor_are_fired_by_another_thread`, `threads_that_sleep_are_not_woken_by_nothing`; `tests/runtime/reactors.rs` `the_sockets_of_a_worker_that_computes_are_served`, `the_timers_of_a_worker_that_computes_fire`, `an_idle_runtime_wakes_nobody` |
| T2 | Thread `smol-1` starts with the first `smol::spawn` and runs the global executor. `SMOL_THREADS` sets the number, 1 by default | `smol/src/spawn.rs` | change (user, 2026-12-26): threads `snap-worker-<i>` of the runtime's own, started with the runtime and not with the first task, so that a refused thread is an error there and, once each has a reactor, a `block_on` that never spawns has somebody to poll for it (`docs/QA.md`, R41, R42). One for each CPU by default (a task that blocks the only one would stop everything), and `RuntimeConfig::worker_threads` sets another number. Each sleeps in the poller of its own reactor while it has no task, and runs the tasks whose events it sees there (T5). **verified**: `there_is_a_worker_for_each_cpu_by_default_and_they_start_with_the_runtime`, `the_workers_are_threads_of_the_runtime_from_its_start`, `never_more_polls_at_once_than_workers` |
| T3 | Threads `blocking-N` start on demand, up to 500 (`BLOCKING_MAX_THREADS`, 1 to 10000), and exit after 500 ms idle | `blocking/src/lib.rs` | change: threads `snap-blocking-N` of a pool of its own (`pool/`, copied from `adaptif-gatotkaca-threadpool`), 512 by default, one of them stays, the others exit after 10 s idle. **verified**: `tasks_run_while_every_blocking_thread_waits_for_one` |
| T4 | Thread `async-process` starts only if a child process exists and no task runs `driver()`. `smol::spawn`'s executor runs it, so it is normally absent | `async-process/src/lib.rs` | drop: no process support (confirmed by the user, 2026-12-26) |
| T5 | A thread in `block_on` polls the reactor itself while it waits. After 500 µs without its own wake-up it stops, wakes `async-io` and parks | `driver.rs` `block_on` | change (user, 2026-12-26; it was `same`): a worker, and a thread of local tasks, sleeps in the poller of a reactor that is its own, sees its events there and runs their tasks. It shares the poller with nobody, so there is no turn to give up and no 500 µs. A thread in `block_on` owns no reactor and parks; what it waits for is in the workers' reactors. Only on a runtime without workers it polls, the one reactor, if it is the thread that runs the queue (`docs/QA.md`, R49, R50). **verified**: `io/tests/reactor/driver.rs` `an_event_wakes_only_the_thread_of_its_reactor`, `a_wake_up_ends_the_sleep_wherever_the_thread_is`, `a_thread_that_parks_polling_fires_its_timers_itself`, `timers_from_many_threads_are_all_fired`; `tests/runtime/reactors.rs` `an_event_wakes_the_worker_of_its_reactor_and_no_other`, `the_sockets_of_a_worker_inside_block_in_place_are_served` |
| T6 | Nothing shuts down. Reactor, global executor and blocking pool are statics; tasks of the global executor are not dropped at exit | `reactor.rs`, `spawn.rs` | change: graceful, then forced shutdown, as the interface requires. **verified**: `shutdown_is_clean_when_the_tasks_flush`, `shutdown_aborts_what_is_stuck_and_drops_every_future` |
| T7 | One reactor and one blocking pool per process | same | change: one blocking pool per runtime, and a reactor for each of its workers and each of its threads of local tasks (user, 2026-12-26; `docs/QA.md`, R49, R54). **verified**: `io/tests/signals.rs`: many runtimes' reactors in one process; `tests/runtime/reactors.rs` `a_pinned_thread_sleeps_in_a_reactor_of_its_own` |

## Executor (`async-executor`)

| Id | How smol does it | Source | Decision for snap |
|---|---|---|---|
| E1 | The executor has no threads. It runs while some thread polls `run`, `tick` or `try_tick` | `Executor::run` | change: the runtime's worker threads run tasks. Current-thread mode keeps the smol shape inside `block_on`. **verified**: `a_current_thread_runtime_runs_tasks_only_in_block_on` |
| E2 | One unbounded global queue. Every wake pushes to it, also from a worker | `Executor::schedule` | change: a wake on a worker goes to that worker's ring (E3), or, from a running task, next on its thread (E6). The inject queue, a `VecDeque` behind a lock, takes what comes from other threads, and nothing else: a ring does not overflow. It keeps the order in which one thread spawns. **verified**: `tasks_start_in_the_order_they_were_spawned` |
| E3 | Each runner also has a local queue of 512, and steals half of another queue when it runs dry | `Runner::runnable`, `steal` | change: a ring for each worker, lock-free as smol's, of 256 at first, and half is stolen, by a worker that has run dry, from a random one on. A full ring grows instead of sending tasks to the global queue: no limit of 512 and no second path (`docs/QA.md`, R43). At most half of the workers that are awake look into the rings of the others at a time, as in tokio. **verified**: `a_task_may_spawn_more_than_its_lane_holds`, `tasks_that_one_task_spawns_are_stolen_by_the_other_workers_and_each_runs_once`, `a_shutdown_while_workers_steal_drops_every_future_once` |
| E4 | Fairness: every 64 tasks a runner takes from the global queue | `Runner::runnable` | same, every 64 tasks: a share of the global queue goes to the end of the worker's ring, so that the order of the queue is kept. **verified**: `two_tasks_that_keep_waking_each_other_let_the_queue_run` |
| E5 | After 200 tasks a runner yields once, so the future passed to `run` gets polled | `State::run` | change: after 61 tasks a worker looks for events, tokio's number, as in current-thread mode. With a ring of its own a worker can be busy for long without ever running dry |
| E6 | At most one sleeping runner is notified at a time; one that finds work notifies the next | `State::notify`, `Ticker` | change: the protocol of `adaptif-gatotkaca-threadpool`, which is tokio's, on that pool's state word and bitmap of sleepers (`Sleepers` in `pool/`, no lock): nobody is woken while a worker searches, and the last one to find something wakes the next only if there is more. It makes a round trip over TCP a quarter shorter with 8 workers. A task woken by a running one waits for the end of that poll and is next on its thread, at most three in a row and on one budget, as in tokio (user, 2026-12-26). **verified**: `a_task_woken_by_a_task_runs_next_on_its_thread`, `of_two_tasks_woken_in_one_poll_the_first_goes_to_another_thread`, `two_tasks_that_keep_waking_each_other_let_the_queue_run`, `a_woken_task_runs_on_the_budget_that_its_waker_left` |
| E7 | No cooperative budget. A task that is always ready holds its thread | no budget in the crate | change: 128 units per poll, for the future of `block_on` too. **verified**: `a_busy_task_lets_others_run_when_its_budget_is_used_up` |
| E8 | Dropping the executor wakes every task and empties the queue, so their futures are dropped | `Drop for Executor` | same, as the forced part of shutdown. **verified**: `shutdown_aborts_what_is_stuck_and_drops_every_future` |
| E9 | `LocalExecutor` runs `!Send` futures on the thread that owns it | `LocalExecutor` | change: the interface wants numbered local threads. Current-thread mode keeps the smol shape. **verified**: `pinned_tasks_stay_on_the_thread_of_their_index` |
| E10 | The global executor's threads catch panics and carry on | `spawn.rs` | same: caught per task. **verified**: `a_panic_is_the_output` |
| E11 | One thread runs many tasks at once: a task that waits gives the thread back until it is woken | `State::run`, `RawTask::run` | same (user, 2026-12-26). Tested with one task thread and many waiting tasks. **verified**: `one_thread_runs_ten_thousand_tasks_that_wait_at_once` |

## Tasks (`async-task`)

| Id | How smol does it | Source | Decision for snap |
|---|---|---|---|
| K1 | One allocation holds the state, schedule function, and future or output, managed by hand-written unsafe code | `raw.rs` | same (user, 2026-12-26): `raw.rs` adapted in an unsafe crate of its own, `task/`, on std alone. The state machine is compiled once instead of once per future, for compile time. **ported** |
| K2 | **Dropping a `Task` cancels it**; `detach()` lets it run | `Drop for Task` | **change**: dropping the handle detaches, as the interface and tokio require. **verified**: `dropping_the_handle_lets_the_task_run_on` |
| K3 | Cancelling an idle task schedules it once more, so the executor drops the future, not the caller | `set_canceled` | same. **verified**: `aborting_an_idle_task_schedules_it_once_more` |
| K4 | Cancelling a running task takes effect when its poll returns, and an output of that poll is dropped | `RawTask::run` | change: that output is kept, as tokio does. **verified**: `an_abort_during_the_poll_takes_effect_after_it`, `an_output_made_while_being_aborted_is_kept` |
| K5 | `cancel().await` waits until the future is dropped, and gives the output if it had finished | `Task::cancel` | change: `abort()`, then await the handle. **verified**: `aborting_a_scheduled_task_drops_the_future_when_it_runs` |
| K6 | Awaiting a cancelled task panics; `fallible()` gives `None` instead | `Future for Task` | change: `JoinError`, cancelled. **verified**: `dropping_the_runnable_cancels_the_task` |
| K7 | A panic in a task resumes in whoever awaits it | `propagate_panic(true)` | change: `JoinError` with the payload. **verified**: `a_panic_is_the_output` |
| K8 | A task woken while running is scheduled again after the poll. Several wakes make one run | `state.rs` | same. **verified**: `wakes_before_the_poll_make_one_runnable` |
| K9 | A `!Send` task panics if it is polled or dropped on another thread than its own | `runnable.rs` `Checked` | same, as the safety net behind the local threads. **verified**: `a_local_future_is_not_touched_by_another_thread` |
| K10 | Tasks can carry metadata, build without std, and use `portable-atomic` | `runnable.rs`, `header.rs` | drop: nothing here needs them |
| K11 | A panic while a cancelled future is dropped is that of the thread that drops it | `RawTask::run` | change: it is contained, and the task counts as cancelled. tokio reports it as a panic of the task. **verified**: `a_panic_in_the_destructor_changes_nothing` |

## `block_on`

| Id | How smol does it | Source | Decision for snap |
|---|---|---|---|
| B1 | Parks the thread on a parker cached per thread | `driver.rs` | same, with `thread::park`: the thread owns no reactor, and what it waits for is in the workers'. **verified**: `block_on_gives_the_output_and_waits_for_wakes` |
| B2 | Nested `block_on` is allowed, also inside a task; it makes a new parker | `driver.rs` | change: panics on a worker, as the interface asks, except in `block_in_place`. **verified**: `block_on_panics_on_a_worker_and_not_in_place` |

## Reactor and timers (`async-io`)

**Networking follows smol to the letter, without its bugs** (user, 2026-12-26). This covers R1 to R8, R11 and N1 to N13. The runtime interface sits on top
without changing what is underneath: it asks that a source stays ready until the caller clears it, which is one flag per direction above
smol's futures. Which thread polls is in T1 and T5.

| Id | How smol does it | Source | Decision for snap |
|---|---|---|---|
| R1 | Built on `polling`, in one-shot mode. Sources are added with no interest; waiting turns it on | `Registration::add` | change (user, 2026-12-26; it was `same`): on `polling`, in one-shot mode, but a source is in no poller when it is made. It is added at its first wait, with what is waited for, to the reactor of the thread that polls then: a worker's own, or for a thread that is no worker the next of the workers' in turn. So the event is seen where the task runs. What the poller refuses, the same descriptor twice in one poller for example, is the error of that first wait, not of `Async::new` (`docs/QA.md`, R51). **verified**: `tests/runtime/reactors.rs` `a_socket_joins_the_reactor_of_the_worker_that_first_waits_for_it`; `io/tests/reactor/net.rs` `a_socket_can_be_in_a_poller_once_and_the_attempt_does_no_harm` |
| R2 | After an event, interest is re-armed for the direction that still has waiters | `ReactorLock::react` | same. **verified**: `io/tests/reactor/net.rs` `tcp_duplex` |
| R3 | Poll rounds are numbered, and a waiter accepts only events from a newer round | `Source::poll_ready` | same, with a counter for each reactor: a source takes the one of the reactor it is in. The interface's ready flag sits above it. **verified**: `io/tests/reactor/readiness.rs` |
| R4 | `poll_readable` keeps the last waker per direction and wakes the one it replaces. The `readable()` futures keep any number | `Direction` | same, both. **verified**: `io/tests/reactor/net.rs` `poll_readable_keeps_the_last_waker_and_wakes_the_one_before`, `several_tasks_may_wait_for_one_direction` |
| R5 | `Async::new` sets the source non-blocking. An operation is tried first and waits only on `WouldBlock` | `Async::read_with` | same |
| R6 | After one wake-up the operation is retried without checking readiness again | `optimistic` | same |
| R7 | Dropping an `Async` deregisters first, then closes | `Drop for Async` | same. **verified**: `io/tests/reactor/net.rs` `closed_sockets_leave_nothing_behind` |
| R8 | Source keys come from a slab and are reused | `Reactor::insert_io` | same, with a small slab of our own instead of the crate, one for each reactor. A late event for an old key is a spurious wake-up, and the retry in R5 absorbs it; an event for a key that the source does not have in that reactor is not passed on |
| R9 | Timers sit in a `BTreeMap` by instant and id. Changes go through a queue of 1000, applied at the next poll | `Reactor::timer_ops` | same map, without the queue, one for each reactor: a timer is in the reactor of the thread that set it and remembers which, so any thread takes it out (`docs/QA.md`, R56). **verified**: `io/tests/reactor/net.rs` `timers_fire_in_order_and_can_be_removed`; `io/tests/reactor/driver.rs` `a_timer_is_removed_from_the_reactor_it_is_in`; `tests/runtime/reactors.rs` `a_timer_set_on_one_worker_is_dropped_and_reset_on_another` |
| R10 | Every new timer wakes the poller | `insert_timer` | change: only a new earliest timer of its reactor does, and only while that reactor's thread waits in the poller. If the thread runs tasks instead and the reactor is watched, the timer is set in the kernel for whoever watches (`docs/QA.md`, R56). **verified**: `io/tests/reactor/driver.rs` `a_timer_set_from_another_thread_fires_on_time_on_the_thread_of_its_reactor`, `the_timers_of_a_busy_reactor_are_fired_by_another_thread` |
| R11 | A panic in a waker is caught, so the I/O thread survives | `react` | same. **verified**: the same test |
| R12 | An interval first fires after one period. After a stall, missed ticks come in a burst | `Stream for Timer` | **change**: first tick at once, missed ticks skipped, as the interface requires. **verified**: `tests/runtime/interface.rs` `interval_ticks_at_period`, `interval_skips_missed_ticks` |
| R13 | A duration too large to represent never fires | `Timer::after` | same. **verified**: `tests/runtime/snap.rs` `a_sleep_that_never_ends_waits_and_can_be_timed_out` |
| R14 | Setting a timer to another time takes it out and puts it in again, for the same waker | `Timer::set_at` | same, only that a later time is put in when the earlier one has fired. It wakes nobody before its time. **verified**: `tests/runtime/snap.rs` `a_timer_that_is_set_to_an_earlier_time_wakes_its_task_then_and_not_before` |

## Blocking pool (`blocking`)

| Id | How smol does it | Source | Decision for snap |
|---|---|---|---|
| P1 | One `VecDeque` and a condvar behind a mutex | `Executor` | change: no lock: each thread that calls has a lane of its own in the blocking pool (a ring that grows), which holds blocking work beyond the limit too. The job in the lane is the task itself. Tasks wait in a `VecDeque`. **verified**: `tasks_run_while_every_blocking_thread_waits_for_one` |
| P2 | Grows when queued work exceeds five times the idle threads | `grow_pool` | change: the pool keeps a spare thread while below its limit: a thread that takes a job while no other is idle starts one more |
| P3 | If the OS refuses a thread, the limit drops to the current count | `grow_pool` | change: the pool tries again on the next work. **verified**: `refused_thread_start_is_retried_by_the_next_spawn` (`pool/tests/pool/blocking.rs`) |
| P4 | `Unblock` streams a blocking reader or writer through an 8 MB pipe on a pool thread | `Unblock` | drop: one pool job per operation |

## Files, network, signals, processes

| Id | How smol does it | Source | Decision for snap |
|---|---|---|---|
| F1 | Every file call is `std::fs` on the blocking pool | `async-fs` | same. **verified**: `tests/runtime/interface.rs` `on_the_pool` |
| F2 | `File` reads ahead through `Unblock`. Written data can be lost if the file is dropped without a flush | `async-fs` `File` | change: a finished write has reached the OS. **verified**: `tests/runtime/interface.rs` `cursor_io` |
| N1 | TCP connect is non-blocking: wait until writable, then read the socket error | `Async::<TcpStream>::connect` | same (user, 2026-12-26) on unix and Windows. Other systems, where std can only block, are gated by `cfg` and use the blocking pool. **verified**: `io/tests/reactor/net.rs` `tcp_connect`, `a_connect_may_be_dropped_while_it_waits`; `smol_parity` against async-net. On Windows only compiled |
| N2 | Address literals are parsed directly; names are resolved on the blocking pool | `async-net/src/addr.rs` | same. **verified**: `tests/runtime/interface.rs` `resolve_finds_addresses` |
| N3 | With several addresses, connect and bind try them in order and return the last error; with none, `InvalidInput` | `async-net/src/tcp.rs`, `udp.rs` | same, in the shim. The interface takes one address. **verified**: `tokio-shim/tests/shim.rs` `a_connection_carries_bytes_both_ways_and_ends`, `a_socket_says_what_it_cannot_do` |
| N4 | Binding is std's own bind, with std's backlog, then the socket is set non-blocking and registered | `Async::<TcpListener>::bind` | same. Only when the caller sets the interface's `reuse_port` or `backlog`, which smol does not have, is the socket built by hand. **verified**: `io/tests/reactor/net.rs` `listening_with_options`; `smol_parity` |
| N5 | Accept is tried first, then waits; the accepted stream is set non-blocking and registered | `Async::<TcpListener>::accept` | same. **verified**: `io/tests/reactor/net.rs` `accept_may_be_dropped` |
| N6 | A stream tries the operation, and on `WouldBlock` waits on a readiness future that it keeps, then tries again. Every clone of a stream has its own, so several can wait | `async-net` `poll_read`, `poll_write` | same. **verified**: `smol_parity` `clones_wait_on_their_own`, `writing_to_a_peer_that_is_gone` |
| N7 | Flush calls std's flush. Close shuts down the write side at once, and its error is returned: on macOS a second close is one, where tokio hides it | `poll_flush`, `poll_close` | same, but a second close is no error (user, 2026-12-26), as in tokio, for TCP and Unix streams. **verified**: `smol_parity` `closing_and_writing_after_it`, `tests/runtime/snap.rs` `shutting_a_stream_down_twice_is_no_error` |
| N8 | Datagram send and receive are tried first, then wait. Connecting a datagram socket is one direct call | `Async::<UdpSocket>`, `Async::<UnixDatagram>` | same. **verified**: `io/tests/reactor/net.rs` `udp_send_recv`, `uds_datagrams` |
| N9 | A Unix connect waits until writable, then asks for the peer's address to learn whether it worked. On Linux a listener with a full queue therefore shows as "not connected" | `Async::<UnixStream>::connect` | same, quirk kept. **verified**: `smol_parity` `unix_connects_that_fail`, on macOS |
| N10 | New sockets are close-on-exec, and on macOS and most BSDs set not to raise `SIGPIPE` | `connect` | same. **verified**: `smol_parity` `the_flags_of_the_sockets` |
| N11 | On Windows, connect marks the new socket as **inheritable by child processes**. std does the opposite | `connect`, `SetHandleInformation` | change (user, 2026-12-26): not copied. It looks like a mistake in smol, since children then hold the connection open |
| N12 | `UdpSocket::peek_from` does not wait: it returns `WouldBlock`, unlike every other call | `async-net/src/udp.rs` | drop: neither the interface nor the shim's scope has it |
| N13 | A waiting socket waits forever, since nothing shuts down (T6) | `reactor.rs` | change: after the runtime's shutdown a wait returns an error, as the interface requires, in whichever reactor the socket is or would have joined. **verified**: `io/tests/reactor/net.rs` `stopping_ends_every_wait`; `io/tests/reactor/driver.rs` `stopping_while_a_reactor_is_watched` |
| S1 | `signal-hook-registry` runs a handler that writes the signal number to a socket pair. An earlier handler is still called | `async-signal/src/pipe.rs` | change: our own handler, no crate. It replaces the earlier one. **verified**: `io/tests/signals.rs` |
| S2 | On Windows, a console handler feeds a channel | `windows_registry` | same idea |
| C1 | Children are reaped through process handles (Windows, Linux with pidfd), else through SIGCHLD | `async-process/src/reaper` | drop: not in the interface |
| N14 | If asking the poller again fails for one source, the round ends there, and the tasks that were about to be woken are forgotten: they hang | `ReactorLock::react`, the `?` in the event loop | **change** (user, 2026-12-26): everybody is woken and the error is kept for the end of the round. Seen by reading; it takes a failing `epoll_ctl` or `kevent` |

## Locks and channels

The interface has none. Only the shim has some, and it follows **tokio's** behaviour, not smol's.

| Id | How smol does it | Source | Decision for snap |
|---|---|---|---|
| L1 | `Mutex` is fair on average: a waiter starved for 0.5 ms forces a fair turn | `async-lock/src/mutex.rs` | drop: the target needs no async mutex |
| L2 | `RwLock` prefers writers | `async-lock/src/rwlock.rs` | drop, as L1 |
| L3 | Channels have many senders and many receivers, and close when either side is gone | `async-channel` | change: tokio's `mpsc` and `oneshot`, in the shim. **verified**: `just test-tokio` |

## Rows that change what a smol user would see

K2 (drop detaches), K6 and K7 (errors, not panics), B2 (no nested `block_on` on a worker), R12 (interval ticks), S1 (signal handlers
replaced), E6 (a woken task waits for the poll that woke it), N7 (closing twice) and R1 (a poller's refusal of a socket comes with the
first wait, not when the socket is wrapped). The interface requires all of them except S1, which is our choice to save a crate, and E6,
N7 and R1, which the user decided. T1 and T5 change who polls, which a smol user sees only as threads: there is no `async-io` thread.
