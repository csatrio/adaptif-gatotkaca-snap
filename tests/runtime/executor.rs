//! The executor: its workers, lanes, budgets, shutdown and the threads that the system refuses.
#![allow(clippy::expect_used, reason = "in a test, a missing value is the failure")]

use std::cell::Cell;
use std::collections::HashSet;
use std::future::{Future, poll_fn};
use std::io::ErrorKind;
use std::net::UdpSocket;
use std::num::NonZeroUsize;
use std::pin::Pin;
use std::rc::Rc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering::SeqCst};
use std::sync::mpsc::{Receiver, RecvTimeoutError, Sender, channel};
use std::sync::{Arc, Barrier, Mutex, MutexGuard, PoisonError};
use std::task::{Context, Poll, Wake, Waker};
use std::thread::{self, ThreadId};
use std::time::{Duration, Instant};

use adaptif_gatotkaca_runtime::fs::GatotkacaFs;
use adaptif_gatotkaca_runtime::net::GatotkacaNet;
use adaptif_gatotkaca_runtime::runtime::ShutdownResult;
use adaptif_gatotkaca_runtime::timers::GatotkacaTimer;
use adaptif_gatotkaca_snap::contracts::task::TaskHandle;
use adaptif_gatotkaca_snap::testing;
use adaptif_gatotkaca_snap::timers::TimerScope;
use adaptif_gatotkaca_snap::{RuntimeConfig, SnapFs, SnapHandle, SnapNet, SnapRuntime, budget};
use gatotkaca_snap_core::Async;

fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}

/// The longest a test waits. Only a failure takes it.
const PATIENCE: Duration = Duration::from_secs(20);

fn config(workers: usize, blocking: usize) -> RuntimeConfig {
    RuntimeConfig { worker_threads: NonZeroUsize::new(workers), max_blocking_threads: NonZeroUsize::new(blocking) }
}

fn runtime(workers: usize, blocking: usize) -> SnapRuntime {
    SnapRuntime::new(&config(workers, blocking)).expect("threads")
}

/// Opened once; tasks wait for it.
#[derive(Clone, Default)]
struct Gate(Arc<Mutex<(bool, Vec<Waker>)>>);

impl Gate {
    fn open(&self) {
        let mut state = lock(&self.0);
        state.0 = true;
        let wakers = std::mem::take(&mut state.1);
        drop(state);
        wakers.into_iter().for_each(Waker::wake);
    }

    fn waiting(&self) -> usize {
        lock(&self.0).1.len()
    }

    fn passed(&self) -> impl Future<Output = ()> + Send + 'static {
        let state = self.0.clone();
        poll_fn(move |cx| {
            let mut state = lock(&state);
            if state.0 {
                return Poll::Ready(());
            }
            state.1.push(cx.waker().clone());
            Poll::Pending
        })
    }
}

fn eventually(what: &str, mut holds: impl FnMut() -> bool) {
    let start = Instant::now();
    while !holds() {
        assert!(start.elapsed() < PATIENCE, "not in time: {what}");
        thread::sleep(Duration::from_micros(200));
    }
}

/// Runs `test` on a thread of its own, so that a deadlock is a failure and not a hang.
fn in_time<T: Send + 'static>(test: impl FnOnce() -> T + Send + 'static) -> T {
    let (done, is_done) = channel();
    let running = thread::spawn(move || {
        let _ = done.send(test());
    });
    match is_done.recv_timeout(PATIENCE) {
        Ok(output) => output,
        Err(RecvTimeoutError::Timeout) => panic!("the test hangs"),
        Err(RecvTimeoutError::Disconnected) => match running.join() {
            Err(payload) => std::panic::resume_unwind(payload),
            Ok(()) => unreachable!("it sends before it ends"),
        },
    }
}

#[test]
fn block_on_gives_the_output_and_waits_for_wakes() {
    let rt = runtime(2, 2);
    assert_eq!(rt.block_on(async { 42 }), 42);
    let gate = Gate::default();
    let opener = gate.clone();
    let task = rt.handle().spawn(async move { opener.open() });
    rt.block_on(gate.passed());
    assert!(rt.block_on(task).is_ok());
}

/// What a poll calls may park the thread, as std's `RwLock` does on some systems, and so use up the token of a wake-up that came during
/// the poll. The thread must not sleep then.
#[test]
fn a_poll_that_uses_up_the_park_token_loses_no_wake_up() {
    fn greedy(mut polls: u32) -> impl Future<Output = ()> {
        poll_fn(move |cx| {
            if polls == 0 {
                return Poll::Ready(());
            }
            polls -= 1;
            cx.waker().wake_by_ref();
            thread::park_timeout(Duration::from_millis(20));
            Poll::Pending
        })
    }
    in_time(|| {
        runtime(1, 1).block_on(greedy(3));
        let rt = SnapRuntime::current_thread(&config(1, 1)).expect("no threads needed");
        rt.block_on(greedy(3));
        assert!(rt.block_on(rt.handle().spawn(greedy(3))).is_ok());
        // Also while the shutdown runs what is left.
        let left = rt.handle().spawn(greedy(3));
        assert_eq!(rt.shutdown(None), ShutdownResult::Clean);
        assert!(left.is_finished());
    });
}

/// The point of the workers: tasks that wait hold no thread.
#[test]
fn one_thread_runs_ten_thousand_tasks_that_wait_at_once() {
    in_time(|| {
        const TASKS: usize = 10_000;
        let rt = runtime(1, 1);
        let gate = Gate::default();
        let tasks: Vec<_> = (0..TASKS)
            .map(|number| {
                let gate = gate.clone();
                rt.handle().spawn(async move {
                    let before = thread::current().id();
                    gate.passed().await;
                    budget::YieldNow::default().await;
                    (number, before, thread::current().id())
                })
            })
            .collect();
        // All of them wait at the same time.
        eventually("every task waits", || gate.waiting() == TASKS);
        gate.open();
        let mut threads: HashSet<ThreadId> = HashSet::new();
        for (number, task) in tasks.into_iter().enumerate() {
            let (output, before, after) = rt.block_on(task).expect("it ends");
            assert_eq!(output, number);
            threads.extend([before, after]);
        }
        assert_eq!(threads.len(), 1);
    });
}

/// `PARITY.md`, T2.
#[test]
fn there_is_a_worker_for_each_cpu_by_default_and_they_start_with_the_first_task() {
    in_time(|| {
        let rt = SnapRuntime::new(&RuntimeConfig::default()).expect("threads");
        let cpus = thread::available_parallelism().map_or(1, NonZeroUsize::get);
        assert_eq!(rt.handle().worker_count(), cpus);
        rt.block_on(async {});
        thread::sleep(Duration::from_millis(5));
        assert_eq!(testing::places(&rt.handle()), (0, 0));
        assert!(rt.block_on(rt.handle().spawn(async {})).is_ok());
        eventually("all of them sleep", || testing::places(&rt.handle()) == (cpus, 0));
    });
}

/// More than a lane holds, from a task: the rest goes through the shared queue. Then a worker that blocks must not keep them.
#[test]
fn a_task_may_spawn_more_than_its_lane_holds() {
    in_time(|| {
        for workers in [1, 4] {
            let rt = runtime(workers, 2);
            let handle = rt.handle();
            let ran = Arc::new(AtomicUsize::new(0));
            let seen = ran.clone();
            let spawning = rt.handle().spawn(async move {
                let tasks: Vec<_> = (0..3000)
                    .map(|_| {
                        let seen = seen.clone();
                        handle.spawn(async move { seen.fetch_add(1, SeqCst) })
                    })
                    .collect();
                if workers > 1 {
                    // All but the last, which is next on this thread, are taken from it by the others.
                    let start = Instant::now();
                    while seen.load(SeqCst) < 2999 && start.elapsed() < PATIENCE {
                        thread::yield_now();
                    }
                }
                let before = seen.load(SeqCst);
                for task in tasks {
                    assert!(task.await.is_ok());
                }
                before
            });
            assert_eq!(rt.block_on(spawning).expect("it ends"), if workers > 1 { 2999 } else { 0 });
            assert_eq!(ran.load(SeqCst), 3000);
        }
    });
}

#[test]
fn never_more_polls_at_once_than_workers() {
    in_time(|| {
        let rt = runtime(3, 2);
        let (now, most) = (Arc::new(AtomicUsize::new(0)), Arc::new(AtomicUsize::new(0)));
        let tasks: Vec<_> = (0..300)
            .map(|_| {
                let (now, most) = (now.clone(), most.clone());
                rt.handle().spawn(async move {
                    for _ in 0..5 {
                        most.fetch_max(now.fetch_add(1, SeqCst) + 1, SeqCst);
                        thread::sleep(Duration::from_micros(20));
                        now.fetch_sub(1, SeqCst);
                        budget::YieldNow::default().await;
                    }
                })
            })
            .collect();
        for task in tasks {
            assert!(rt.block_on(task).is_ok());
        }
        assert_eq!(most.load(SeqCst), 3);
    });
}

#[test]
fn tasks_start_in_the_order_they_were_spawned() {
    in_time(|| {
        let rt = runtime(1, 1);
        let order = Arc::new(Mutex::new(Vec::new()));
        // Keeps the one worker until all are queued.
        let (hold, held) = channel::<()>();
        let first = rt.handle().spawn(async move { held.recv().is_err() });
        let tasks: Vec<_> = (0..100)
            .map(|number| {
                let order = order.clone();
                rt.handle().spawn(async move { lock(&order).push(number) })
            })
            .collect();
        drop(hold);
        assert!(rt.block_on(first).is_ok());
        for task in tasks {
            assert!(rt.block_on(task).is_ok());
        }
        assert_eq!(*lock(&order), (0..100).collect::<Vec<_>>());
    });
}

/// `PARITY.md`, E6: also with a free worker, so that what the task goes on to do is seen as a whole.
#[test]
fn a_task_woken_by_a_task_runs_next_on_its_thread() {
    in_time(|| {
        let rt = runtime(4, 1);
        for _ in 0..20 {
            let gate = Gate::default();
            let done = Arc::new(AtomicBool::new(false));
            let (mut passed, seen) = (Box::pin(gate.passed()), done.clone());
            // Its first poll goes on after it left its waker, as that of a preempted thread does.
            let lingering = poll_fn(move |cx| {
                let poll = passed.as_mut().poll(cx);
                if poll.is_pending() {
                    thread::sleep(Duration::from_millis(5));
                }
                poll
            });
            let woken = rt.handle().spawn(async move {
                lingering.await;
                (seen.load(SeqCst), thread::current().id())
            });
            // Not only that it left its waker: woken inside that poll, it would rightly stay on its own thread. A worker sleeps only after
            // its poll has ended.
            eventually("it waits, and no thread polls it", || gate.waiting() == 1 && testing::places(&rt.handle()) == (4, 0));
            let waker = rt.handle().spawn(async move {
                gate.open();
                thread::sleep(Duration::from_millis(2));
                done.store(true, SeqCst);
                thread::current().id()
            });
            let here = rt.block_on(waker).expect("it ends");
            assert_eq!(rt.block_on(woken).expect("it ends"), (true, here));
        }
    });
}

#[test]
fn of_two_tasks_woken_in_one_poll_the_first_goes_to_another_thread() {
    in_time(|| {
        let rt = runtime(2, 1);
        let handle = rt.handle();
        let task = rt.handle().spawn(async move {
            let (sender, receiver) = channel();
            let second_sender = sender.clone();
            drop(handle.spawn(async move { sender.send(1) }));
            drop(handle.spawn(async move { second_sender.send(2) }));
            // Blocks its thread, so only another one can send this.
            let first = receiver.recv();
            (first, receiver.recv_timeout(Duration::from_millis(20)))
        });
        assert_eq!(rt.block_on(task).expect("it ends"), (Ok(1), Err(RecvTimeoutError::Timeout)));
    });
}

/// Neither uses any budget: only the limit on polls in a row lets the third one run.
#[test]
fn two_tasks_that_keep_waking_each_other_let_the_queue_run() {
    in_time(|| {
        let rt = runtime(1, 1);
        let stop = Arc::new(AtomicBool::new(false));
        let wakers: Arc<Mutex<[Option<Waker>; 2]>> = Arc::default();
        let players: Vec<_> = (0..2)
            .map(|me| {
                let (stop, wakers) = (stop.clone(), wakers.clone());
                rt.handle().spawn(poll_fn(move |cx| {
                    let mut both = lock(&wakers);
                    both[me] = Some(cx.waker().clone());
                    let other = both[1 - me].take();
                    drop(both);
                    other.into_iter().for_each(Waker::wake);
                    if stop.load(SeqCst) { Poll::Ready(()) } else { Poll::Pending }
                }))
            })
            .collect();
        thread::sleep(Duration::from_millis(5));
        let third = rt.handle().spawn(async move { stop.store(true, SeqCst) });
        assert!(rt.block_on(third).is_ok());
        for player in players {
            assert!(rt.block_on(player).is_ok());
        }
    });
}

#[test]
fn a_woken_task_runs_on_the_budget_that_its_waker_left() {
    in_time(|| {
        for (used, expected) in [(1, ["first", "woken", "queued"]), (128, ["first", "queued", "woken"])] {
            let rt = runtime(1, 1);
            let order = Arc::new(Mutex::new(Vec::new()));
            // Keeps the one worker until both are queued, and has left the shared queue before they come.
            let (hold, held) = channel::<()>();
            let (runs, is_running) = channel();
            let holder = rt.handle().spawn(async move { runs.send(()).is_ok() && held.recv().is_err() });
            is_running.recv().expect("it runs");
            let (handle, theirs) = (rt.handle(), order.clone());
            let first = rt.handle().spawn(async move {
                for _ in 0..used {
                    poll_fn(budget::poll_proceed).await;
                }
                lock(&theirs).push("first");
                handle.spawn(async move { lock(&theirs).push("woken") }).await
            });
            let theirs = order.clone();
            let queued = rt.handle().spawn(async move { lock(&theirs).push("queued") });
            drop(hold);
            assert!(rt.block_on(holder).is_ok());
            assert!(rt.block_on(first).expect("it ends").is_ok());
            assert!(rt.block_on(queued).is_ok());
            assert_eq!(*lock(&order), expected);
        }
    });
}

/// With one thread to spare, one of the two keeps its place and blocks it.
#[test]
fn a_task_spawned_before_block_in_place_runs_also_when_the_place_is_kept() {
    in_time(|| {
        for _ in 0..20 {
            let rt = runtime(2, 1);
            let tasks: Vec<_> = (0..2)
                .map(|_| {
                    let handle = rt.handle();
                    rt.handle().spawn(async move {
                        let (sender, receiver) = channel();
                        let before = sender.clone();
                        drop(handle.spawn(async move { before.send(()) }));
                        handle.block_in_place(|| {
                            // And one from inside.
                            drop(handle.spawn(async move { sender.send(()) }));
                            receiver.recv().is_ok() && receiver.recv().is_ok()
                        })
                    })
                })
                .collect();
            for task in tasks {
                assert!(rt.block_on(task).expect("it ends"));
            }
            eventually("every place is taken again, and they sleep", || testing::places(&rt.handle()) == (2, 0));
        }
    });
}

#[test]
fn a_forced_shutdown_drops_a_task_that_waits_for_the_end_of_a_poll() {
    in_time(|| {
        let rt = runtime(1, 1);
        let handle = rt.handle();
        let (kept, is_dropped) = channel::<()>();
        let (release, released) = channel::<()>();
        let (spawned, is_spawned) = channel();
        let stuck = rt.handle().spawn(async move {
            drop(handle.spawn(async move { kept.send(()) }));
            let _ = spawned.send(());
            released.recv().is_err()
        });
        is_spawned.recv().expect("it runs");
        assert_eq!(rt.shutdown(Some(Duration::from_millis(20))), ShutdownResult::TimedOut);
        // The poll before it has not ended.
        assert_eq!(is_dropped.recv_timeout(PATIENCE), Err(RecvTimeoutError::Disconnected));
        drop(release);
        assert!(rt.block_on(stuck).expect("the output of its last poll is kept"));
    });
}

/// The reason for two pools: blocking calls that wait for a task cannot keep it from running.
#[test]
fn tasks_run_while_every_blocking_thread_waits_for_one() {
    in_time(|| {
        let rt = runtime(1, 4);
        let (sender, receiver) = channel::<()>();
        let receiver = Arc::new(Mutex::new(receiver));
        // Eight for four threads: half of them queue.
        let calls: Vec<_> = (0..8)
            .map(|_| {
                let receiver = receiver.clone();
                rt.handle().spawn_blocking(move || lock(&receiver).recv().is_ok())
            })
            .collect();
        let task = rt.handle().spawn(async move {
            for _ in 0..8 {
                let _ = sender.send(());
                budget::YieldNow::default().await;
            }
        });
        assert!(rt.block_on(task).is_ok());
        for call in calls {
            assert!(rt.block_on(call).expect("it ends"));
        }
    });
}

#[test]
fn every_worker_may_block_in_place_for_a_task_that_is_not_started() {
    in_time(|| {
        let rt = runtime(2, 8);
        let tasks: Vec<_> = (0..6)
            .map(|_| {
                let handle = rt.handle();
                rt.handle().spawn(async move {
                    let (sender, receiver) = channel();
                    let inner = handle.spawn(async move { sender.send(7).is_ok() });
                    let got = handle.block_in_place(|| receiver.recv());
                    // Twice in one poll: the place is gone already.
                    handle.block_in_place(|| ());
                    assert!(inner.await.expect("it ends"));
                    got.ok()
                })
            })
            .collect();
        for task in tasks {
            assert_eq!(rt.block_on(task).expect("it ends"), Some(7));
        }
        // As many workers as before.
        eventually("every place is taken again, and they sleep", || testing::places(&rt.handle()) == (2, 0));
    });
}

#[test]
fn block_on_panics_on_a_worker_and_not_in_place() {
    in_time(|| {
        let rt = Arc::new(runtime(1, 2));
        let inner = rt.clone();
        let task = rt.handle().spawn(async move { inner.block_on(async {}) });
        assert!(rt.block_on(task).expect_err("it panics").is_panic());
        let inner = rt.clone();
        let task = rt.handle().spawn(async move {
            let handle = inner.handle();
            handle.block_in_place(|| inner.block_on(async { 5 }))
        });
        assert_eq!(rt.block_on(task).expect("it ends"), 5);
        let inner = rt.clone();
        assert_eq!(rt.block_on(rt.handle().spawn_blocking(move || inner.block_on(async { 6 }))).expect("it ends"), 6);
    });
}

#[test]
fn a_busy_task_lets_others_run_when_its_budget_is_used_up() {
    in_time(|| {
        let rt = runtime(1, 1);
        let stop = Arc::new(AtomicBool::new(false));
        let stopped = stop.clone();
        let busy = rt.handle().spawn(async move {
            let mut turns = 0_u64;
            while !stopped.load(SeqCst) {
                poll_fn(budget::poll_proceed).await;
                turns += 1;
            }
            turns
        });
        let other = rt.handle().spawn(async move { stop.store(true, SeqCst) });
        assert!(rt.block_on(other).is_ok());
        assert!(rt.block_on(busy).expect("it ends") >= 128);
    });
}

#[test]
fn the_budget_is_per_poll_and_can_be_lifted() {
    let rt = runtime(1, 1);
    let task = rt.handle().spawn(async {
        let mut polls = 0;
        let mut left = 300;
        poll_fn(|cx| {
            polls += 1;
            while left > 0 {
                std::task::ready!(budget::poll_proceed(cx));
                left -= 1;
            }
            assert!(budget::has_remaining());
            Poll::Ready(())
        })
        .await;
        let free = budget::Unconstrained::new(async {
            for _ in 0..1000 {
                poll_fn(|cx| {
                    assert!(budget::poll_proceed(cx).is_ready());
                    Poll::Ready(())
                })
                .await;
            }
        });
        free.await;
        polls
    });
    assert_eq!(rt.block_on(task).expect("it ends"), 3);
    // No budget outside a task.
    assert!(budget::has_remaining());
}

#[test]
fn pinned_tasks_stay_on_the_thread_of_their_index() {
    in_time(|| {
        let rt = runtime(3, 1);
        let round = || -> Vec<ThreadId> {
            (0..3)
                .map(|index| {
                    let task = rt.handle().spawn_local_on(index, move || async move {
                        let shared = Rc::new(Cell::new(0));
                        let here = thread::current().id();
                        for _ in 0..10 {
                            shared.set(shared.get() + 1);
                            budget::YieldNow::default().await;
                            assert_eq!(here, thread::current().id());
                        }
                        assert_eq!(SnapHandle::try_current().and_then(|handle| handle.current_worker()), Some(index));
                        (shared.get(), here)
                    });
                    let (count, thread) = rt.block_on(task).expect("it ends");
                    assert_eq!(count, 10);
                    thread
                })
                .collect()
        };
        let first = round();
        assert_eq!(first, round());
        assert_eq!(first.iter().collect::<HashSet<_>>().len(), 3);
    });
}

#[test]
#[should_panic(expected = "no worker 2")]
fn there_is_no_worker_past_the_last() {
    drop(runtime(2, 1).handle().spawn_local_on(2, || async {}));
}

#[test]
fn a_blocking_call_is_cancelled_only_before_it_starts() {
    in_time(|| {
        let rt = runtime(1, 1);
        let (release, wait) = channel::<()>();
        let (started, is_started) = channel();
        let running = rt.handle().spawn_blocking(move || {
            let _ = started.send(());
            wait.recv().is_err()
        });
        assert!(is_started.recv().is_ok());
        let ran = Arc::new(AtomicBool::new(false));
        let seen = ran.clone();
        let queued = rt.handle().spawn_blocking(move || seen.store(true, SeqCst));
        running.abort();
        queued.abort();
        drop(release);
        assert!(rt.block_on(running).expect("a call that started runs to its end"));
        assert!(rt.block_on(queued).expect_err("it never ran").is_cancelled());
        assert!(!ran.load(SeqCst));
    });
}

#[test]
fn a_current_thread_runtime_runs_tasks_only_in_block_on() {
    in_time(|| {
        let rt = SnapRuntime::current_thread(&config(1, 1)).expect("no threads needed");
        let here = thread::current().id();
        let ran = Arc::new(AtomicUsize::new(0));
        let seen = ran.clone();
        let task = rt.handle().spawn(async move {
            seen.fetch_add(1, SeqCst);
            thread::current().id()
        });
        thread::sleep(Duration::from_millis(5));
        assert_eq!(ran.load(SeqCst), 0);
        // A future that is not `Send`, on the same thread.
        let shared = Rc::new(Cell::new(0));
        let seen = shared.clone();
        let local = rt.handle().spawn_here(async move {
            budget::YieldNow::default().await;
            seen.set(3);
            seen
        });
        assert_eq!(rt.block_on(task).expect("it ends"), here);
        assert_eq!(rt.block_on(local).expect("it ends").get(), 3);
        // The main future and an endlessly busy task share the thread.
        let busy = rt.handle().spawn(async {
            loop {
                budget::YieldNow::default().await;
            }
        });
        for _ in 0..5 {
            rt.block_on(budget::YieldNow::default());
        }
        busy.abort();
        assert!(rt.block_on(busy).expect_err("aborted").is_cancelled());
        assert_eq!(rt.block_on(rt.handle().spawn_blocking(|| 4)).expect("it ends"), 4);
    });
}

#[test]
fn two_threads_in_block_on_share_a_current_thread_runtime() {
    in_time(|| {
        let rt = Arc::new(SnapRuntime::current_thread(&config(1, 1)).expect("no threads needed"));
        let gate = Gate::default();
        let (other, passed) = (rt.clone(), gate.passed());
        let waiting = thread::spawn(move || {
            other.block_on(passed);
            // Now it has to run the tasks itself, once the first thread is done.
            other.block_on(other.handle().spawn(async { 9 })).expect("it ends")
        });
        let opener = gate.clone();
        assert!(rt.block_on(rt.handle().spawn(async move { opener.open() })).is_ok());
        assert_eq!(waiting.join().expect("it ends"), 9);
    });
}

/// The thread of local tasks is not the one in `block_on`, which has to be woken.
#[test]
fn a_local_task_wakes_a_task_of_a_current_thread_runtime() {
    in_time(|| {
        let rt = SnapRuntime::current_thread(&config(1, 1)).expect("no threads needed");
        let gate = Gate::default();
        let task = rt.handle().spawn(gate.passed());
        let opener = gate.clone();
        drop(rt.handle().spawn_local(move || async move {
            // By now the other thread sleeps.
            eventually("the task waits", || opener.waiting() == 1);
            thread::sleep(Duration::from_millis(30));
            opener.open();
        }));
        assert!(rt.block_on(task).is_ok());
    });
}

/// Each task is cancelled, and the next one tries again.
#[test]
fn a_local_task_whose_thread_cannot_start_is_cancelled() {
    in_time(|| {
        let rt = SnapRuntime::current_thread(&config(1, 1)).expect("no threads needed");
        testing::refuse_pools(&rt.handle(), true);
        for _ in 0..2 {
            assert!(rt.block_on(rt.handle().spawn_local(|| async {})).expect_err("no thread").is_cancelled());
        }
        assert_eq!(rt.handle().live_tasks(), 0);
        testing::refuse_pools(&rt.handle(), false);
        assert_eq!(rt.block_on(rt.handle().spawn_local(|| async { 7 })).expect("it ends"), 7);
        assert_eq!(rt.shutdown(None), ShutdownResult::Clean);
    });
}

/// A pool runtime whose task pool gets no more than `threads` threads.
fn runtime_with_task_threads(workers: usize, threads: usize) -> SnapRuntime {
    runtime_with_threads(workers, threads, 1)
}

/// The blocking pool gets as many as it may have.
fn runtime_with_threads(workers: usize, threads: usize, blocking: usize) -> SnapRuntime {
    testing::refuse_threads_past(Some(threads));
    let rt = runtime(workers, blocking);
    testing::refuse_threads_past(None);
    rt
}

/// The worker has the only thread, and keeps it.
#[test]
fn a_local_task_of_a_pool_runtime_whose_thread_is_refused_is_cancelled() {
    in_time(|| {
        let rt = runtime_with_task_threads(1, 1);
        assert_eq!(rt.block_on(rt.handle().spawn(async { 1 })).expect("it ends"), 1);
        for _ in 0..3 {
            let error = rt.block_on(rt.handle().spawn_local(|| async {})).expect_err("no thread");
            assert!(error.is_cancelled() && error.refusal().is_some(), "{error}");
        }
        assert_eq!(rt.block_on(rt.handle().spawn(async { 2 })).expect("it ends"), 2);
        assert_eq!(rt.handle().live_tasks(), 0);
        assert_eq!(rt.shutdown(None), ShutdownResult::Clean);
    });
}

/// The thread of the local tasks has the only thread, and keeps it.
#[test]
fn a_task_whose_workers_are_all_refused_is_cancelled() {
    in_time(|| {
        let rt = runtime_with_task_threads(2, 1);
        assert_eq!(rt.block_on(rt.handle().spawn_local_on(0, || async { 1 })).expect("it ends"), 1);
        for _ in 0..3 {
            for task in [rt.handle().spawn(async {}), rt.handle().spawn_local_on(1, || async {})] {
                let error = rt.block_on(task).expect_err("no thread");
                assert!(error.is_cancelled() && error.refusal().is_some(), "{error}");
            }
        }
        assert_eq!(rt.block_on(rt.handle().spawn_local_on(0, || async { 2 })).expect("it ends"), 2);
        assert_eq!(rt.handle().live_tasks(), 0);
        assert_eq!(rt.shutdown(None), ShutdownResult::Clean);
    });
}

/// The only thread gives its place away, and nobody can take it. It comes back to it, whatever else waits for a thread.
#[test]
fn a_worker_whose_successor_is_refused_goes_on_after_block_in_place() {
    in_time(|| {
        let rt = runtime_with_task_threads(1, 1);
        for round in 0..100 {
            let handle = rt.handle();
            let (local, next) = rt
                .block_on(
                    rt.handle().spawn(async move {
                        handle.block_in_place(|| (handle.spawn_local(|| async {}), handle.spawn(async move { round })))
                    }),
                )
                .expect("it ends");
            assert!(rt.block_on(local).expect_err("no thread").refusal().is_some());
            assert_eq!(rt.block_on(next).expect("it ends"), round);
        }
        assert_eq!(rt.shutdown(None), ShutdownResult::Clean);
    });
}

/// Whoever comes first gets the threads. Each of the others hears that there is none for it, however the refusals meet the new tasks.
#[test]
fn no_task_waits_for_ever_while_threads_are_refused() {
    in_time(|| {
        for round in 0..200 {
            let rt = runtime_with_task_threads(2, 1 + round % 3);
            let start = Barrier::new(4);
            thread::scope(|scope| {
                for number in 0..4 {
                    let (rt, start) = (&rt, &start);
                    scope.spawn(move || {
                        start.wait();
                        for _ in 0..5 {
                            let task = match number {
                                0 | 1 => rt.handle().spawn_local_on(number, || async {}),
                                _ => rt.handle().spawn(async {}),
                            };
                            if let Err(error) = rt.block_on(task) {
                                assert!(error.refusal().is_some(), "{error}");
                            }
                        }
                    });
                }
            });
            assert_eq!(rt.shutdown(None), ShutdownResult::Clean);
            assert_eq!(rt.handle().live_tasks(), 0);
        }
    });
}

/// The only worker waits in place, for something that only its successor could run, and the system refuses that one. The thread of the blocking pool
/// runs it, and still has time for its own calls.
#[test]
fn a_wait_in_place_ends_although_the_successor_is_refused() {
    in_time(|| {
        let rt = runtime_with_task_threads(1, 1);
        // Each `wait` is one of a worker that gave its place away.
        let waits_in_place = |wait: fn(&SnapHandle) -> u32| {
            let handle = rt.handle();
            let outer = rt.handle().spawn(async move { handle.block_in_place(|| wait(&handle)) });
            rt.block_on(outer).expect("it ends")
        };
        for _ in 0..50 {
            assert_eq!(waits_in_place(|rt| rt.block_on(rt.spawn(async { 1 })).expect("it runs")), 1);
            // A blocking call, which has the one thread that stands in.
            assert_eq!(waits_in_place(|rt| rt.block_on(rt.spawn_blocking(|| 2)).expect("it runs")), 2);
            // A task that waits for a blocking call, and goes on after it.
            let call = |rt: &SnapHandle| {
                let inner = rt.clone();
                rt.block_on(rt.spawn(async move { inner.spawn_blocking(|| 3).await.expect("it runs") })).expect("it runs")
            };
            assert_eq!(waits_in_place(call), 3);
            // One that a timer wakes, and one that is waited for in another way than by `block_on`.
            let timer = |rt: &SnapHandle| {
                let (inner, (tell, told)) = (rt.clone(), channel());
                let _task = rt.spawn(async move {
                    inner.sleep(Duration::from_millis(1)).await;
                    tell.send(4).expect("somebody waits");
                });
                told.recv().expect("it runs")
            };
            assert_eq!(waits_in_place(timer), 4);
        }
        // More turns than one, and a blocking call in between: tasks that are always ready do not keep the thread.
        let busy = |rt: &SnapHandle| {
            let stop = Arc::new(AtomicBool::new(false));
            let stopped = stop.clone();
            let busy = rt.spawn(async move {
                while !stopped.load(SeqCst) {
                    budget::YieldNow::default().await;
                }
                5
            });
            rt.block_on(rt.spawn_blocking(move || stop.store(true, SeqCst))).expect("it has its turn");
            rt.block_on(busy).expect("it runs")
        };
        assert_eq!(waits_in_place(busy), 5);
        // The worker is back.
        let name = rt.block_on(rt.handle().spawn(async { thread::current().name().map(String::from) })).expect("it runs");
        assert!(name.is_some_and(|name| name.starts_with("snap-task")));
        assert_eq!(rt.shutdown(None), ShutdownResult::Clean);
    });
}

/// Two workers give their places away and wait for tasks, again and again, as do the tasks that others run in their place. Some runtimes end in the middle.
#[test]
fn stand_ins_come_and_go_with_the_workers() {
    in_time(|| {
        for round in 0..100 {
            // Room for the eight that wait, and one that runs what they wait for.
            let rt = runtime_with_threads(2, 2, 9);
            let tasks: Vec<_> = (0..8)
                .map(|number| {
                    let handle = rt.handle();
                    rt.handle().spawn(async move { handle.block_in_place(|| handle.block_on(handle.spawn(async move { number })).is_ok()) })
                })
                .collect();
            if round % 4 == 0 {
                assert!(matches!(rt.shutdown(Some(Duration::ZERO)), ShutdownResult::Clean | ShutdownResult::TimedOut));
                continue;
            }
            for task in tasks {
                assert!(rt.block_on(task).expect("it ends"));
            }
            assert_eq!(rt.shutdown(None), ShutdownResult::Clean);
        }
    });
}

/// A number without a bound is one, too.
#[test]
fn any_number_of_blocking_threads_may_be_allowed() {
    in_time(|| {
        let rt = runtime(1, usize::MAX);
        assert_eq!(rt.block_on(rt.handle().spawn(async { 1 })).expect("it ends"), 1);
        assert_eq!(rt.block_on(rt.handle().spawn_local(|| async { 2 })).expect("a thread of its own"), 2);
        assert_eq!(rt.shutdown(None), ShutdownResult::Clean);
    });
}

/// A thread that gave its place away still ends its last poll, held up by a waker, when the next one gives its place away. All threads that the
/// pool may have are busy for a moment, and none was refused.
#[test]
fn a_local_task_waits_for_a_thread_that_is_about_to_leave() {
    struct Slow(Mutex<Receiver<()>>, Sender<()>);
    impl Wake for Slow {
        fn wake(self: Arc<Self>) {
            let _ = self.1.send(());
            let _ = lock(&self.0).recv();
        }
    }
    in_time(|| {
        let rt = runtime(1, 1);
        let ((leave, may_leave), (tell, leaves)) = (channel(), channel());
        let waker = Waker::from(Arc::new(Slow(Mutex::new(may_leave), tell)));
        let handle = rt.handle();
        let first = rt.handle().spawn(async move {
            handle.block_in_place(|| ());
            // Of this thread, which wakes whoever waits for its timers when it stops being a worker.
            let mut sleep = handle.sleep(PATIENCE).with_scope(TimerScope::Local);
            assert!(Pin::new(&mut sleep).poll(&mut Context::from_waker(&waker)).is_pending());
            // Kept: a timer that is dropped wakes nobody.
            Some(sleep)
        });
        let sleep = rt.block_on(first).expect("it ends");
        leaves.recv().expect("the first thread is on its way out");
        let ((release, wait), (tell, blocks), handle) = (channel::<()>(), channel(), rt.handle());
        let second = rt.handle().spawn(async move {
            handle.block_in_place(|| {
                let _ = tell.send(());
                wait.recv().is_err()
            })
        });
        blocks.recv().expect("the second thread gave its place away, too");
        // A worker is there again: it has the last thread.
        assert_eq!(rt.block_on(rt.handle().spawn(async { 1 })).expect("it ends"), 1);
        let local = rt.handle().spawn_local(|| async { 2 });
        drop(leave);
        let local = rt.block_on(local);
        drop((release, sleep));
        assert!(rt.block_on(second).expect("it ends"));
        assert_eq!(local.expect("there is a thread for it"), 2);
    });
}

#[test]
fn a_blocking_call_whose_pool_cannot_start_tells_the_error_of_the_system() {
    in_time(|| {
        let rt = SnapRuntime::current_thread(&config(1, 1)).expect("no threads needed");
        testing::refuse_pools(&rt.handle(), true);
        let error = rt.block_on(rt.handle().spawn_blocking(|| ())).expect_err("no thread");
        assert!(error.is_cancelled());
        assert_eq!(error.refusal().map(|error| error.kind()), Some(ErrorKind::OutOfMemory));
        testing::refuse_pools(&rt.handle(), false);
        assert_eq!(rt.block_on(rt.handle().spawn_blocking(|| 7)).expect("it ends"), 7);
    });
}

/// `SnapError`: a constant, with nothing on the heap.
#[test]
fn files_and_lookups_without_a_thread_or_a_runtime_have_errors_of_their_own() {
    in_time(|| {
        let rt = SnapRuntime::current_thread(&config(1, 1)).expect("no threads needed");
        let told = |kind| {
            let file = rt.block_on(SnapFs::new(&rt.handle()).metadata(".")).expect_err("no file");
            let lookup = rt.block_on(SnapNet::new(&rt.handle()).resolve("localhost", 1)).map(drop).expect_err("no lookup");
            for error in [file, lookup] {
                assert_eq!((error.kind(), error.get_ref().is_none()), (kind, true), "{error}");
            }
        };
        testing::refuse_pools(&rt.handle(), true);
        told(ErrorKind::ResourceBusy);
        testing::refuse_pools(&rt.handle(), false);
        assert_eq!(rt.shutdown(None), ShutdownResult::Clean);
        told(ErrorKind::NotConnected);
    });
}

/// A task that is dropped by the shutdown takes its socket along, and that wakes a task which is dropped then, with a socket of its own.
#[test]
fn shutdown_drops_tasks_that_wait_for_each_others_sockets() {
    in_time(|| {
        let rt = runtime(2, 1);
        let waiting = Arc::new(AtomicUsize::new(0));
        let socket = || Async::new(rt.handle().reactor(), UdpSocket::bind(("127.0.0.1", 0)).expect("a socket")).expect("registered");
        for _ in 0..32 {
            let (first, second) = (socket(), socket());
            let mut ready = first.readable();
            drop(rt.handle().spawn(async move {
                let _first = first;
                std::future::pending::<()>().await;
            }));
            let waiting = waiting.clone();
            drop(rt.handle().spawn(async move {
                let _second = second;
                poll_fn(|cx| {
                    let polled = Pin::new(&mut ready).poll(cx);
                    waiting.fetch_add(1, SeqCst);
                    polled
                })
                .await
            }));
        }
        eventually("all wait", || waiting.load(SeqCst) == 32);
        rt.stop_and_wait(None);
        assert_eq!(rt.handle().live_tasks(), 0);
    });
}

#[test]
fn shutdown_is_clean_when_the_tasks_flush() {
    in_time(|| {
        for current_thread in [false, true] {
            let rt = if current_thread { SnapRuntime::current_thread(&config(1, 1)) } else { SnapRuntime::new(&config(2, 1)) };
            let rt = rt.expect("threads");
            let flushed = Arc::new(AtomicUsize::new(0));
            for index in [None, Some(0)] {
                let (token, flushed) = (rt.handle().shutdown_token(), flushed.clone());
                let work = move || async move {
                    token.cancelled().await;
                    budget::YieldNow::default().await;
                    flushed.fetch_add(1, SeqCst);
                };
                drop(match index {
                    None => rt.handle().spawn(work()),
                    Some(index) => rt.handle().spawn_local_on(index, work),
                });
            }
            assert_eq!(rt.shutdown(None), ShutdownResult::Clean);
            assert_eq!(flushed.load(SeqCst), 2);
            assert_eq!(rt.shutdown(None), ShutdownResult::AlreadyShutDown);
        }
    });
}

#[test]
fn shutdown_aborts_what_is_stuck_and_drops_every_future() {
    struct Counted(Arc<AtomicUsize>);
    impl Drop for Counted {
        fn drop(&mut self) {
            self.0.fetch_add(1, SeqCst);
        }
    }
    in_time(|| {
        for current_thread in [false, true] {
            let rt = if current_thread { SnapRuntime::current_thread(&config(1, 1)) } else { SnapRuntime::new(&config(2, 1)) };
            let rt = rt.expect("threads");
            let drops = Arc::new(AtomicUsize::new(0));
            let mut tasks = Vec::new();
            for number in 0..20 {
                let counted = Counted(drops.clone());
                let stuck = move || async move {
                    let _counted = counted;
                    if number % 2 == 0 {
                        std::future::pending::<()>().await;
                    }
                    loop {
                        budget::YieldNow::default().await;
                    }
                };
                tasks.push(if number < 10 { rt.handle().spawn(stuck()) } else { rt.handle().spawn_local_on(0, stuck) });
            }
            assert_eq!(rt.shutdown(Some(Duration::from_millis(30))), ShutdownResult::TimedOut);
            // The pinned ones are dropped by their thread, soon.
            eventually("every future is dropped", || drops.load(SeqCst) == 20);
            for task in tasks {
                assert!(rt.block_on(task).expect_err("aborted").is_cancelled());
            }
            eventually("no task is counted", || rt.handle().live_tasks() == 0);
        }
    });
}

#[test]
fn work_is_refused_after_the_shutdown_began() {
    in_time(|| {
        let rt = runtime(1, 1);
        let handle = rt.handle();
        assert_eq!(rt.shutdown(None), ShutdownResult::Clean);
        let ran = Arc::new(AtomicUsize::new(0));
        let count = || {
            let ran = ran.clone();
            move || ran.fetch_add(1, SeqCst)
        };
        let (a, b, c) = (count(), count(), count());
        let refused = [
            handle.spawn(async move { a() }),
            handle.spawn_blocking(b),
            handle.spawn_local_on(0, move || {
                c();
                async { 0 }
            }),
        ];
        for task in refused {
            assert!(rt.block_on(task).expect_err("refused").is_cancelled());
        }
        assert_eq!(ran.load(SeqCst), 0);
    });
}

#[test]
fn mandatory_blocking_work_survives_the_shutdown() {
    in_time(|| {
        let rt = runtime(1, 1);
        let (release, wait) = channel::<()>();
        let _running = rt.handle().spawn_blocking(move || wait.recv().is_err());
        let wrote = Arc::new(AtomicUsize::new(0));
        let (first, second) = (wrote.clone(), wrote.clone());
        let mandatory = rt.handle().spawn_blocking_mandatory(move || first.fetch_add(1, SeqCst));
        let optional = rt.handle().spawn_blocking(move || second.fetch_add(10, SeqCst));
        assert_eq!(rt.shutdown(Some(Duration::from_millis(10))), ShutdownResult::TimedOut);
        drop(release);
        assert!(rt.block_on(mandatory).is_ok());
        assert!(rt.block_on(optional).expect_err("cancelled").is_cancelled());
        assert_eq!(wrote.load(SeqCst), 1);
    });
}

#[test]
fn the_current_handle_follows_the_thread() {
    let rt = runtime(1, 1);
    let id = rt.handle().runtime_id();
    let current = || SnapHandle::try_current().map(|handle| handle.runtime_id());
    assert_eq!(current(), None);
    assert_eq!(rt.block_on(async move { current() }), Some(id));
    assert_eq!(rt.block_on(rt.handle().spawn(async move { current() })).expect("it ends"), Some(id));
    assert_eq!(rt.block_on(rt.handle().spawn_blocking(current)).expect("it ends"), Some(id));
    let other = runtime(1, 1);
    let guard = rt.handle().enter();
    let inner = other.handle().enter();
    assert_eq!(current(), Some(other.handle().runtime_id()));
    drop(inner);
    assert_eq!(current(), Some(id));
    drop(guard);
    assert_eq!(current(), None);
}

/// Wakes from many threads, aborts and joins at once: nothing is lost and nothing hangs.
#[test]
fn wakes_and_aborts_from_everywhere_lose_nothing() {
    in_time(|| {
        for round in 0..20 {
            let rt = runtime(1 + round % 4, 4);
            let gates: Vec<Gate> = (0..200).map(|_| Gate::default()).collect();
            let tasks: Vec<_> = gates
                .iter()
                .enumerate()
                .map(|(number, gate)| {
                    let (gate, handle) = (gate.clone(), rt.handle());
                    rt.handle().spawn(async move {
                        gate.passed().await;
                        if number % 3 == 0 {
                            let _ = handle.spawn_blocking(|| ()).await;
                        }
                        budget::YieldNow::default().await;
                        number
                    })
                })
                .collect();
            thread::scope(|scope| {
                for part in gates.chunks(50) {
                    scope.spawn(move || part.iter().for_each(Gate::open));
                }
                scope.spawn(|| tasks.iter().step_by(7).for_each(TaskHandle::abort));
            });
            for (number, task) in tasks.into_iter().enumerate() {
                match rt.block_on(task) {
                    Ok(output) => assert_eq!(output, number),
                    Err(error) => assert!(error.is_cancelled() && number % 7 == 0),
                }
            }
            assert_eq!(rt.shutdown(Some(PATIENCE)), ShutdownResult::Clean);
        }
    });
}

#[test]
fn a_future_dropped_by_the_shutdown_finds_its_runtime_and_nothing_runs_after_the_wait() {
    struct Looks(std::sync::mpsc::Sender<Option<u64>>);
    impl Drop for Looks {
        fn drop(&mut self) {
            let _ = self.0.send(SnapHandle::try_current().map(|handle| handle.runtime_id()));
        }
    }
    for rt in [runtime(1, 1), SnapRuntime::current_thread(&config(1, 1)).expect("a runtime")] {
        let (sent, looked) = channel();
        let looks = Looks(sent);
        drop(rt.handle().spawn(async move {
            let _looks = looks;
            std::future::pending::<()>().await;
        }));
        let running = Arc::new(AtomicBool::new(false));
        let (entered, is_entered) = channel();
        let theirs = running.clone();
        drop(rt.handle().spawn_blocking(move || {
            theirs.store(true, SeqCst);
            entered.send(()).expect("the test waits");
            thread::sleep(Duration::from_millis(30));
            theirs.store(false, SeqCst);
        }));
        is_entered.recv().expect("the call runs");
        rt.stop_and_wait(None);
        assert!(!running.load(SeqCst));
        assert_eq!(looked.recv(), Ok(Some(rt.handle().runtime_id())));
        assert!(SnapHandle::try_current().is_none());
    }
}

/// The thread in `block_on` is the one that runs the tasks: nobody else would while it waits for them.
#[test]
fn a_current_thread_runtime_is_shut_down_from_its_own_block_on() {
    in_time(|| {
        let rt = SnapRuntime::current_thread(&config(1, 1)).expect("threads");
        let result = rt.block_on(async {
            let token = rt.handle().shutdown_token();
            let task = rt.handle().spawn(async move { token.cancelled().await });
            (rt.shutdown(None), task.is_finished())
        });
        assert_eq!(result, (ShutdownResult::Clean, true));
    });
}

#[test]
fn a_task_of_a_current_thread_runtime_waits_in_place_for_another() {
    in_time(|| {
        let rt = Arc::new(SnapRuntime::current_thread(&config(1, 1)).expect("threads"));
        let gate = Gate::default();
        let (inner, opener) = (rt.clone(), gate.clone());
        let task = rt.handle().spawn(async move {
            let handle = inner.handle();
            let other = handle.spawn(async move { opener.passed().await });
            let opens = handle.spawn(async move { gate.open() });
            let ended = handle.block_in_place(|| inner.block_on(async { other.await.is_ok() && opens.await.is_ok() }));
            // The outer `block_on` drives again.
            ended && handle.spawn(async {}).await.is_ok()
        });
        assert!(rt.block_on(task).expect("it ends"));
    });
}

#[test]
fn threads_that_waited_for_their_turn_to_drive_are_forgotten() {
    in_time(|| {
        let rt = Arc::new(SnapRuntime::current_thread(&config(1, 1)).expect("threads"));
        let gate = Gate::default();
        let (driven, passed) = (rt.clone(), gate.passed());
        let drives = thread::spawn(move || driven.block_on(passed));
        eventually("the other thread drives", || gate.waiting() == 1);
        for _ in 0..1000 {
            rt.block_on(async {});
        }
        assert_eq!(testing::waiting_drivers(&rt.handle()), 0);
        gate.open();
        drives.join().expect("it ends");
    });
}

/// Woken by a worker, drops a runtime. Woken by another thread, only says so: `false`.
struct Drops {
    runtime: Mutex<Option<SnapRuntime>>,
    dropped: Mutex<Sender<bool>>,
}

impl Drops {
    fn new() -> (Arc<Self>, Receiver<bool>) {
        let (dropped, is_dropped) = channel();
        (Arc::new(Self { runtime: Mutex::new(None), dropped: Mutex::new(dropped) }), is_dropped)
    }
}

impl Wake for Drops {
    fn wake(self: Arc<Self>) {
        let by_worker = thread::current().name().is_some_and(|name| name.starts_with("snap-task"));
        if by_worker {
            let runtime = lock(&self.runtime).take();
            drop(runtime);
        }
        lock(&self.dropped).send(by_worker).expect("the test waits");
    }
}

/// A datagram socket of `rt`, and what sends to it.
fn mailbox(rt: &SnapRuntime) -> (Arc<Async<UdpSocket>>, impl Fn() + use<>) {
    let socket = UdpSocket::bind("127.0.0.1:0").expect("a socket");
    let (sender, to) = (UdpSocket::bind("127.0.0.1:0").expect("a socket"), socket.local_addr().expect("bound"));
    let send = move || assert_eq!(sender.send_to(b"x", to).expect("sent"), 1);
    (Arc::new(Async::new(rt.handle().reactor(), socket).expect("it is watched")), send)
}

/// A worker that polls gives the turn back when an event wakes a task, and takes it when the runtime's own thread did the same. After a number
/// of events either may have it, and the other one waits.
fn pass_the_turn(rt: &SnapRuntime, events: usize) {
    let (socket, send) = mailbox(rt);
    for _ in 0..events {
        let socket = socket.clone();
        let task = rt.handle().spawn(async move { socket.read_with(|socket| socket.recv(&mut [0; 8])).await });
        thread::sleep(Duration::from_millis(5));
        send();
        eventually("the datagram arrives", || task.is_finished());
    }
    // Long enough for the runtime's own thread to stop looking, and to wait for its turn.
    thread::sleep(Duration::from_millis(50));
}

/// A thread that wakes in its turn to poll must not wait for the runtime's own thread, which may be waiting for that turn.
#[test]
fn a_waker_of_an_event_may_drop_the_runtime_on_the_thread_that_polls() {
    let rt = runtime(1, 1);
    let (socket, send) = mailbox(&rt);
    let (drops, is_dropped) = Drops::new();
    *lock(&drops.runtime) = Some(rt);
    let waker = Waker::from(drops.clone());
    let start = Instant::now();
    loop {
        // Until it is a worker that sees the event.
        assert!(start.elapsed() < PATIENCE, "no worker polls");
        if let Some(rt) = &*lock(&drops.runtime) {
            pass_the_turn(rt, 1);
        }
        let mut readable = socket.readable();
        assert!(Pin::new(&mut readable).poll(&mut Context::from_waker(&waker)).is_pending());
        send();
        if is_dropped.recv_timeout(PATIENCE).expect("the runtime is dropped") {
            return;
        }
        socket.get_ref().recv(&mut [0; 8]).expect("a datagram");
    }
}

/// As above: the timers of the thread fire in its turn, too.
#[test]
fn a_waker_of_a_timer_may_drop_the_runtime_on_the_thread_that_polls() {
    /// Whether it was a worker that dropped the runtime. On a busy machine that may be late, and the timer thread steps in: that has to end as well.
    fn is_dropped_by_a_worker(events: usize) -> bool {
        let rt = runtime(1, 1);
        let handle = rt.handle();
        let (drops, is_dropped) = Drops::new();
        let waker = Waker::from(drops.clone());
        let mut timeout = Box::pin(handle.timeout(Duration::from_millis(500), std::future::pending::<()>()));
        // It stays with the worker, which polled it.
        let _task = handle.spawn(poll_fn(move |_| {
            assert!(timeout.as_mut().poll(&mut Context::from_waker(&waker)).is_pending());
            Poll::<()>::Pending
        }));
        pass_the_turn(&rt, events);
        *lock(&drops.runtime) = Some(rt);
        is_dropped.recv_timeout(PATIENCE).expect("the runtime is dropped")
    }
    // With one of these numbers the worker has the turn when the timer fires.
    for events in [1, 2, 3, 4] {
        assert!((0..20).any(|_| is_dropped_by_a_worker(events)), "a worker drives its timers");
    }
}
