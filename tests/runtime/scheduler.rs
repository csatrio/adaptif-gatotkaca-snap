//! The workers and their rings: what the scheduler promises, seen from outside.
#![allow(clippy::unwrap_used, clippy::expect_used, reason = "in a test, a missing value is the failure")]

use std::collections::HashSet;
use std::num::NonZeroUsize;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering::SeqCst};
use std::sync::mpsc::channel;
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::{Duration, Instant};

use adaptif_gatotkaca_runtime::runtime::ShutdownResult;
use adaptif_gatotkaca_snap::{RuntimeConfig, SnapRuntime, budget};

/// The longest a test waits. Only a failure takes it.
const PATIENCE: Duration = Duration::from_secs(20);

fn runtime(workers: usize, blocking: usize) -> SnapRuntime {
    let config = RuntimeConfig { worker_threads: NonZeroUsize::new(workers), max_blocking_threads: NonZeroUsize::new(blocking) };
    SnapRuntime::new(&config).unwrap()
}

fn eventually(what: &str, mut holds: impl FnMut() -> bool) {
    let start = Instant::now();
    while !holds() {
        assert!(start.elapsed() < PATIENCE, "not in time: {what}");
        thread::sleep(Duration::from_micros(200));
    }
}

fn thread_name() -> String {
    thread::current().name().unwrap_or_default().to_owned()
}

/// `PARITY.md`, T2: the workers are threads of the runtime's own, one for each index, and the first tasks of a runtime, however
/// quickly they come, find every one of them. (That they are there before any task is seen from inside:
/// `there_is_a_worker_for_each_cpu_by_default_and_they_start_with_the_runtime`.)
#[test]
fn the_workers_are_threads_of_the_runtime_from_its_start() {
    const WORKERS: usize = 3;
    let rt = runtime(WORKERS, 2);
    let (entered, all_entered) = (Arc::new(AtomicUsize::new(0)), Arc::new(AtomicBool::new(false)));
    // Each holds its thread until all of them run: three tasks need three workers.
    let tasks: Vec<_> = (0..WORKERS)
        .map(|_| {
            let (entered, all_entered) = (entered.clone(), all_entered.clone());
            rt.handle().spawn(async move {
                if entered.fetch_add(1, SeqCst) + 1 == WORKERS {
                    all_entered.store(true, SeqCst);
                }
                let start = Instant::now();
                while !all_entered.load(SeqCst) && start.elapsed() < PATIENCE {
                    thread::yield_now();
                }
                (thread_name(), all_entered.load(SeqCst))
            })
        })
        .collect();
    let names: HashSet<String> = tasks
        .into_iter()
        .map(|task| {
            let (name, all) = rt.block_on(task).unwrap();
            assert!(all, "a task waited for a worker that never came");
            name
        })
        .collect();
    assert_eq!(names, (0..WORKERS).map(|index| format!("snap-worker-{index}")).collect());
    // And they are the same threads later.
    let again = rt.block_on(rt.handle().spawn(async { thread_name() })).unwrap();
    assert!(names.contains(&again), "{again}");
}

/// `PARITY.md`, E3: what one task spawns waits in the ring of its worker, and the other workers take it from there. Each task runs,
/// and once.
#[test]
fn tasks_that_one_task_spawns_are_stolen_by_the_other_workers_and_each_runs_once() {
    const TASKS: usize = 4000;
    for workers in [2, 4, 8] {
        let rt = runtime(workers, 2);
        let handle = rt.handle();
        let runs: Arc<Vec<AtomicUsize>> = Arc::new((0..TASKS).map(|_| AtomicUsize::new(0)).collect());
        let threads = Arc::new(Mutex::new(HashSet::new()));
        let (counted, seen) = (runs.clone(), threads.clone());
        let spawning = rt.handle().spawn(async move {
            let here = thread::current().id();
            let tasks: Vec<_> = (0..TASKS)
                .map(|number| {
                    let (counted, seen) = (counted.clone(), seen.clone());
                    handle.spawn(async move {
                        counted[number].fetch_add(1, SeqCst);
                        seen.lock().unwrap().insert(thread::current().id());
                        // Long enough for the others to come and take.
                        thread::sleep(Duration::from_micros(5));
                        budget::YieldNow::default().await;
                        thread::current().id()
                    })
                })
                .collect();
            // More than the ring holds at first: it grew.
            let mut elsewhere = 0;
            for task in tasks {
                elsewhere += usize::from(task.await.unwrap() != here);
            }
            elsewhere
        });
        let elsewhere = rt.block_on(spawning).unwrap();
        assert!(elsewhere > 0, "no task ended on another worker than the one that spawned it");
        assert!(threads.lock().unwrap().len() > 1);
        assert!(runs.iter().all(|runs| runs.load(SeqCst) == 1), "a task ran twice, or not at all");
        assert_eq!(rt.shutdown(Some(PATIENCE)), ShutdownResult::Clean);
    }
}

/// A shutdown by force while tasks move from ring to ring: every future is dropped, and once. None is left in a ring, in a
/// worker's hands on the way to its ring, or in the slot of the task that runs next.
#[test]
fn a_shutdown_while_workers_steal_drops_every_future_once() {
    struct Counted(Arc<Vec<AtomicUsize>>, usize);
    impl Drop for Counted {
        fn drop(&mut self) {
            self.0[self.1].fetch_add(1, SeqCst);
        }
    }
    const TASKS: usize = 600;
    for round in 0..30 {
        let rt = runtime(2 + round % 4, 2);
        let handle = rt.handle();
        let drops: Arc<Vec<AtomicUsize>> = Arc::new((0..TASKS).map(|_| AtomicUsize::new(0)).collect());
        let started = Arc::new(AtomicUsize::new(0));
        let (counted, begun) = (drops.clone(), started.clone());
        drop(rt.handle().spawn(async move {
            for number in 0..TASKS {
                let (counted, begun) = (Counted(counted.clone(), number), begun.clone());
                drop(handle.spawn(async move {
                    let _counted = counted;
                    begun.fetch_add(1, SeqCst);
                    // Some wake each other's workers for ever, some end, some wait for ever.
                    match number % 3 {
                        0 => loop {
                            budget::YieldNow::default().await;
                        },
                        1 => budget::YieldNow::default().await,
                        _ => std::future::pending::<()>().await,
                    }
                }));
                if number % 64 == 0 {
                    budget::YieldNow::default().await;
                }
            }
        }));
        // In the middle of it, at another moment each round.
        eventually("some tasks run", || started.load(SeqCst) > round * 15);
        assert_eq!(rt.shutdown(Some(Duration::ZERO)), ShutdownResult::TimedOut);
        // A task that was being polled is dropped by its worker, after the poll.
        eventually("every task that was spawned is dropped, and no task is counted", || {
            rt.handle().live_tasks() == 0 && drops.iter().all(|drops| drops.load(SeqCst) <= 1)
        });
        // The task that spawns may have been stopped before the last one: those futures were never made.
        let dropped = drops.iter().filter(|drops| drops.load(SeqCst) == 1).count();
        assert!(dropped >= started.load(SeqCst), "{dropped} dropped, {} started", started.load(SeqCst));
        assert!(drops.iter().all(|drops| drops.load(SeqCst) <= 1), "a future was dropped twice");
        // What is dropped comes first: a future that is made is the first of those that are left.
        let made = drops.iter().take_while(|drops| drops.load(SeqCst) == 1).count();
        assert_eq!(made, dropped, "a future between two dropped ones was not dropped");
    }
}

/// `block_in_place` on a worker: the tasks in its ring, the one that was next on it, and those that come later are run by the thread
/// that takes its place, also when there is no other worker. Afterwards the worker's own thread is the worker again.
#[test]
fn a_worker_that_blocks_in_place_leaves_its_tasks_within_reach() {
    for workers in [1, 3] {
        let rt = runtime(workers, 2);
        let handle = rt.handle();
        let blocking = rt.handle().spawn(async move {
            let own = thread_name();
            let (sender, receiver) = channel();
            // The last one is next on this thread, the others are in its ring.
            for number in 0..10 {
                let sender = sender.clone();
                drop(handle.spawn(async move { sender.send((number, thread_name())) }));
            }
            let inner = handle.clone();
            let got: Vec<(usize, String)> = handle.block_in_place(move || {
                // And one from inside.
                drop(inner.spawn(async move { sender.send((10, thread_name())) }));
                (0..11).map(|_| receiver.recv_timeout(PATIENCE).expect("a task that this thread held did not run")).collect()
            });
            (own, got)
        });
        let (own, got) = rt.block_on(blocking).unwrap();
        assert!(own.starts_with("snap-worker-"), "{own}");
        let mut numbers: Vec<usize> = got.iter().map(|(number, _)| *number).collect();
        numbers.sort_unstable();
        assert_eq!(numbers, (0..11).collect::<Vec<_>>());
        assert!(got.iter().all(|(_, name)| *name != own), "a task ran on the thread that was blocked");
        if workers == 1 {
            // Nobody else could: a thread of the blocking pool was the worker.
            assert!(got.iter().all(|(_, name)| name.starts_with("snap-blocking-")), "{got:?}");
            // Its own thread takes the place back, and the other one leaves.
            eventually("the worker's own thread is the worker again", || {
                rt.block_on(rt.handle().spawn(async { thread_name() })).unwrap() == own
            });
            for _ in 0..100 {
                assert_eq!(rt.block_on(rt.handle().spawn(async { thread_name() })).unwrap(), own);
            }
        }
        assert_eq!(rt.shutdown(Some(PATIENCE)), ShutdownResult::Clean);
    }
}
