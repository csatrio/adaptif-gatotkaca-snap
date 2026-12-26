//! The blocking pool, end to end: each thread's lane, many spawners, growth and keep-alive, mandatory jobs at shutdown, and what
//! becomes of a job that was queued, or came, when the pool shut down.
//!
//! From `tests/unit/blocking.rs` and `tests/pool.rs` of `adaptif-gatotkaca-threadpool`. There a job is a closure with a join handle;
//! here it is [`Call`], which sends its outcome through a channel. The source's tests of clones and of the owner, of the thread
//! hooks and of the spin are of what is not copied.

use std::{
    panic::{AssertUnwindSafe, catch_unwind},
    sync::{Arc, mpsc},
    time::{Duration, Instant},
};

use adaptif_gatotkaca_snap_pool::{BlockingPool, Config, Job, Stats, thread_lanes};

/// The job was dropped unrun.
#[derive(Debug, PartialEq, Eq)]
struct Cancelled;

/// A closure on its way to a worker. It gets `true` when it is run, and `false` when it is dropped unrun.
struct Call {
    work: Option<Box<dyn FnOnce(bool) + Send>>,
    mandatory: bool,
}

impl Job for Call {
    fn run(mut self) {
        if let Some(work) = self.work.take() {
            work(true);
        }
    }

    fn is_mandatory(&self) -> bool {
        self.mandatory
    }
}

impl Drop for Call {
    fn drop(&mut self) {
        if let Some(work) = self.work.take() {
            work(false);
        }
    }
}

type Outcome<R> = mpsc::Receiver<Result<R, Cancelled>>;

fn spawn_with<R: Send + 'static>(pool: &BlockingPool<Call>, mandatory: bool, work: impl FnOnce() -> R + Send + 'static) -> Outcome<R> {
    let (tx, rx) = mpsc::channel();
    let work = move |run: bool| {
        // The receiver may be gone: a test that does not wait for the outcome.
        let _ = tx.send(if run { Ok(work()) } else { Err(Cancelled) });
    };
    pool.spawn(Call { work: Some(Box::new(work)), mandatory });
    rx
}

fn spawn<R: Send + 'static>(pool: &BlockingPool<Call>, work: impl FnOnce() -> R + Send + 'static) -> Outcome<R> {
    spawn_with(pool, false, work)
}

/// The outcome of a job, or a failure if it takes longer than `LONG` (a pool that lost its worker would hang the test instead).
fn wait<R>(outcome: &Outcome<R>) -> Result<R, Cancelled> {
    outcome.recv_timeout(LONG).expect("the pool hung")
}

/// Longer than any test needs. Miri's threads are slow.
const LONG: Duration = Duration::from_secs(if cfg!(miri) { 600 } else { 10 });

fn config(core_threads: usize, max_threads: usize) -> Config {
    Config { core_threads, max_threads, keep_alive: Some(Duration::from_secs(10)), thread_name: "test-blocking".into() }
}

fn pool(core_threads: usize, max_threads: usize) -> BlockingPool<Call> {
    BlockingPool::start(config(core_threads, max_threads)).unwrap()
}

fn fixed(threads: usize) -> BlockingPool<Call> {
    pool(threads, threads)
}

/// A job that holds its worker until the sender it returns is used or dropped. It has started when this returns.
fn hold(pool: &BlockingPool<Call>) -> (mpsc::Sender<()>, Outcome<bool>) {
    let (release, gate) = mpsc::channel::<()>();
    let (started_tx, started) = mpsc::channel::<()>();
    let held = spawn(pool, move || {
        started_tx.send(()).unwrap();
        gate.recv().is_ok()
    });
    started.recv().unwrap();
    (release, held)
}

fn assert_send_sync<T: Send + Sync + std::fmt::Debug>() {}

/// The auto traits and `Debug` of the public types, which no signature shows: a private field that removes one is a break.
#[test]
fn public_types_are_send_sync_and_debug() {
    assert_send_sync::<BlockingPool<Call>>();
    assert_send_sync::<Config>();
    assert_send_sync::<Stats>();
}

// ===== a thread's lane =====

/// Every spawn of a thread on a pool goes through the thread's one lane.
#[test]
fn spawns_of_a_thread_share_its_lane() {
    let pool = fixed(1);
    assert_eq!(thread_lanes(), 0);
    wait(&spawn(&pool, || ())).unwrap();
    wait(&spawn(&pool, || ())).unwrap();
    assert_eq!((pool.lanes(), thread_lanes()), (1, 1));
}

/// A thread that exits releases its lane, and the next thread reuses it.
#[test]
fn exited_threads_give_their_lanes_back() {
    let pool = Arc::new(fixed(1));
    for _ in 0..if cfg!(miri) { 3 } else { 20 } {
        // `join`, not a scope: a scope may end before the thread's thread-locals are destroyed.
        let pool = pool.clone();
        std::thread::spawn(move || wait(&spawn(&pool, || ())).unwrap()).join().unwrap();
    }
    assert_eq!(pool.lanes(), 1);
}

/// Dropping the pool takes this thread's lane on it with it.
#[test]
fn the_pools_drop_releases_this_threads_lane() {
    let pool = fixed(1);
    let other = fixed(1);
    wait(&spawn(&pool, || ())).unwrap();
    wait(&spawn(&other, || ())).unwrap();
    assert_eq!(thread_lanes(), 2);
    drop(pool);
    assert_eq!(thread_lanes(), 1, "the lane on the other pool stays");
    wait(&spawn(&other, || ())).unwrap();
}

/// A lane whose pool was dropped on another thread goes when this thread registers a lane on another pool.
#[test]
fn dead_lanes_go_with_the_next_new_lane() {
    let first = fixed(1);
    wait(&spawn(&first, || ())).unwrap();
    std::thread::spawn(move || drop(first)).join().unwrap();
    assert_eq!(thread_lanes(), 1);
    let second = fixed(1);
    wait(&spawn(&second, || ())).unwrap();
    assert_eq!(thread_lanes(), 1);
    assert_eq!(second.lanes(), 1);
}

/// A job dropped by its own spawn (the pool shut down) drops a capture that spawns again on this thread while the push holds the
/// lane table: on the same pool (its lane, borrowed again), and on a pool without a lane here (a one-off lane, the table being in
/// use). No double borrow; the first is dropped, the second runs.
#[test]
fn spawn_from_a_dropped_jobs_drop() {
    struct SpawnOnDrop {
        same: Arc<BlockingPool<Call>>,
        other: Arc<BlockingPool<Call>>,
        outcomes: mpsc::Sender<Outcome<u32>>,
    }
    impl Drop for SpawnOnDrop {
        fn drop(&mut self) {
            self.outcomes.send(spawn(&self.same, || 1)).unwrap();
            self.outcomes.send(spawn(&self.other, || 2)).unwrap();
        }
    }
    let pool = Arc::new(fixed(1));
    let other = Arc::new(fixed(1));
    // The lane on `pool` is there before the shutdown: the push below then runs inside the table's borrow.
    wait(&spawn(&pool, || ())).unwrap();
    assert!(pool.shutdown(Some(LONG)));
    let (outcomes, rx) = mpsc::channel();
    let guard = SpawnOnDrop { same: pool.clone(), other: other.clone(), outcomes };
    let outer = spawn(&pool, move || drop(guard));
    assert_eq!(wait(&outer), Err(Cancelled));
    assert_eq!(wait(&rx.recv().unwrap()), Err(Cancelled));
    assert_eq!(wait(&rx.recv().unwrap()), Ok(2));
    assert_eq!(thread_lanes(), 1, "no lane on `other` from inside the push");
}

/// `spawn` from another thread-local's destructor, in both orders of the thread's destructors: with its lane table still there, and
/// with the table destroyed (the spawn then takes a lane for that job alone). The job runs either way. std does not fix the order,
/// so the guard is set before and after the table's first use.
#[test]
fn spawn_from_a_thread_local_destructor() {
    struct SpawnOnDrop(Option<(Arc<BlockingPool<Call>>, mpsc::Sender<u32>)>);
    impl Drop for SpawnOnDrop {
        fn drop(&mut self) {
            if let Some((pool, tx)) = self.0.take() {
                drop(spawn(&pool, move || tx.send(7).unwrap()));
            }
        }
    }
    thread_local! {
        static GUARD: std::cell::RefCell<SpawnOnDrop> = const { std::cell::RefCell::new(SpawnOnDrop(None)) };
    }
    for guard_first in [false, true] {
        let pool = Arc::new(fixed(1));
        let (tx, rx) = mpsc::channel();
        let spawner = pool.clone();
        std::thread::spawn(move || {
            let arm = |spawner, tx| GUARD.with(|g| g.borrow_mut().0 = Some((spawner, tx)));
            if guard_first {
                arm(spawner.clone(), tx.clone());
            }
            wait(&spawn(&spawner, || ())).unwrap();
            if !guard_first {
                arm(spawner, tx);
            }
        })
        .join()
        .unwrap();
        assert_eq!(rx.recv_timeout(LONG).unwrap(), 7, "guard first: {guard_first}");
    }
}

/// A thread that spawned and is still alive (its lane in its thread-local) does not keep the pool running: the shutdown elsewhere
/// ends every thread of the pool.
#[test]
fn a_live_spawning_thread_does_not_hold_the_shutdown() {
    let pool = Arc::new(fixed(2));
    let (spawned_tx, spawned) = mpsc::channel::<()>();
    let (release, gate) = mpsc::channel::<()>();
    let spawner = {
        let pool = pool.clone();
        std::thread::spawn(move || {
            wait(&spawn(&pool, || ())).unwrap();
            drop(pool);
            spawned_tx.send(()).unwrap();
            // Alive, with its lane, until released.
            gate.recv().unwrap();
        })
    };
    spawned.recv().unwrap();
    assert!(pool.shutdown(Some(LONG)), "the workers did not stop");
    assert_eq!(pool.stats().threads, 0);
    release.send(()).unwrap();
    spawner.join().unwrap();
}

// ===== jobs =====

#[test]
fn a_job_runs_on_a_named_thread_of_the_pool() {
    let pool = fixed(2);
    assert_eq!(wait(&spawn(&pool, || 2 + 2)), Ok(4));
    let name = wait(&spawn(&pool, || std::thread::current().name().map(str::to_owned))).unwrap();
    assert!(name.as_deref().is_some_and(|name| name.starts_with("test-blocking-")), "{name:?}");
}

/// A panic that a job lets through does not take its worker: the next job still runs. So does one in the drop of a job that
/// the pool cancels.
#[test]
fn a_panic_in_a_job_leaves_the_worker() {
    let pool = fixed(1);
    let (tx, rx) = mpsc::channel();
    pool.spawn(Call {
        work: Some(Box::new(move |_| {
            tx.send(()).unwrap();
            panic!("boom");
        })),
        mandatory: false,
    });
    rx.recv_timeout(LONG).unwrap();
    assert_eq!(wait(&spawn(&pool, || 5)), Ok(5));
    assert_eq!(pool.stats().threads, 1);

    let (release, held) = hold(&pool);
    pool.spawn(Call { work: Some(Box::new(|_| panic!("boom in the drop"))), mandatory: false });
    let mandatory = spawn_with(&pool, true, || 6);
    release.send(()).unwrap();
    assert!(pool.shutdown(Some(LONG)));
    assert_eq!(wait(&held), Ok(true));
    assert_eq!(wait(&mandatory), Ok(6));
}

#[test]
fn every_job_runs() {
    let pool = pool(2, 4);
    let jobs = if cfg!(miri) { 30 } else { 1_000u32 };
    let outcomes: Vec<_> = (0..jobs).map(|i| spawn(&pool, move || i * 2)).collect();
    let sum: u32 = outcomes.iter().map(|outcome| wait(outcome).unwrap()).sum();
    assert_eq!(sum, (0..jobs).map(|i| i * 2).sum::<u32>());
}

/// Scoped threads spawn through one `&BlockingPool`: every job runs once.
#[test]
fn threads_spawn_through_a_shared_reference() {
    let pool = pool(2, 4);
    let jobs = if cfg!(miri) { 20 } else { 2_000u64 };
    let total: u64 = std::thread::scope(|s| {
        let spawners: Vec<_> = (0..4u64)
            .map(|t| {
                let pool = &pool;
                s.spawn(move || {
                    let outcomes: Vec<_> = (0..jobs).map(|i| spawn(pool, move || t * 10_000 + i)).collect();
                    outcomes.iter().map(|outcome| wait(outcome).unwrap()).sum::<u64>()
                })
            })
            .collect();
        spawners.into_iter().map(|s| s.join().unwrap()).sum()
    });
    let expected: u64 = (0..4u64).map(|t| (0..jobs).map(|i| t * 10_000 + i).sum::<u64>()).sum();
    assert_eq!(total, expected);
}

/// A job spawns on its own pool from the worker thread, and waits for that job there.
#[test]
fn a_job_spawns_on_its_own_pool() {
    let pool = Arc::new(pool(1, 2));
    let inner_pool = pool.clone();
    let outer = spawn(&pool, move || wait(&spawn(&inner_pool, || 5)).unwrap() + 1);
    assert_eq!(wait(&outer), Ok(6));
}

/// Six sleeps of 200 ms on six threads overlap: the whole takes about one sleep, not six.
#[test]
#[cfg_attr(miri, ignore = "measures real time")]
fn blocking_jobs_overlap_on_separate_threads() {
    let pool = fixed(6);
    let begin = Instant::now();
    let outcomes: Vec<_> = (0..6).map(|_| spawn(&pool, || std::thread::sleep(Duration::from_millis(200)))).collect();
    for outcome in &outcomes {
        wait(outcome).unwrap();
    }
    let elapsed = begin.elapsed();
    assert!(elapsed >= Duration::from_millis(200), "{elapsed:?}");
    assert!(elapsed < Duration::from_millis(1000), "{elapsed:?}");
}

// ===== growth and keep-alive =====

/// More jobs that block than core threads: the pool grows, so none waits behind another, up to its limit. Beyond it they queue.
#[test]
fn the_pool_grows_to_its_limit_and_queues_the_rest() {
    let pool = pool(1, 3);
    let held: Vec<_> = (0..3).map(|_| hold(&pool)).collect();
    assert_eq!(pool.stats().threads, 3);
    let fourth = spawn(&pool, || 4);
    assert_eq!(fourth.recv_timeout(Duration::from_millis(if cfg!(miri) { 1 } else { 50 })), Err(mpsc::RecvTimeoutError::Timeout));
    assert_eq!(pool.stats().queued, 1);
    for (release, outcome) in held {
        release.send(()).unwrap();
        assert_eq!(wait(&outcome), Ok(true));
    }
    assert_eq!(wait(&fourth), Ok(4));
    assert_eq!(pool.stats().threads, 3);
}

/// The system refuses the spare worker's thread while the only worker takes a job that blocks. The next spawn sees the pool
/// without a spare worker and starts it, so its job does not wait behind the blocked one.
#[test]
fn refused_thread_start_is_retried_by_the_next_spawn() {
    let pool = BlockingPool::<Call>::start(Config { keep_alive: None, ..config(1, 2) }).unwrap();
    pool.refuse_thread_starts(1);
    // The worker tried to start the spare one before it ran the job.
    let (release, held) = hold(&pool);
    assert_eq!(pool.stats().threads, 1);

    let second = spawn(&pool, || ());
    assert_eq!(wait(&second), Ok(()), "the second job waits behind the blocked one");
    assert_eq!(pool.stats().threads, 2);

    release.send(()).unwrap();
    assert_eq!(wait(&held), Ok(true));
}

/// Threads above `core_threads` grow under load and exit once idle for `keep_alive`; the core stays.
#[test]
#[cfg_attr(miri, ignore = "measures real time")]
fn threads_above_core_exit_after_keep_alive() {
    let pool = BlockingPool::<Call>::start(Config { keep_alive: Some(Duration::from_millis(50)), ..config(1, 4) }).unwrap();
    let outcomes: Vec<_> = (0..4).map(|_| spawn(&pool, || std::thread::sleep(Duration::from_millis(200)))).collect();
    std::thread::sleep(Duration::from_millis(100));
    assert!(pool.stats().threads > 1, "{:?}", pool.stats());
    for outcome in &outcomes {
        wait(outcome).unwrap();
    }
    // Idle for well over `keep_alive`: every thread above the core has exited.
    std::thread::sleep(Duration::from_millis(500));
    assert_eq!(pool.stats().threads, 1, "{:?}", pool.stats());
    assert_eq!(wait(&spawn(&pool, || 1)), Ok(1));
}

/// `Duration::MAX` reads as "forever" for the keep-alive and for the wait of the shutdown, and does not take a worker down.
#[test]
fn duration_max_means_forever() {
    let pool = BlockingPool::<Call>::start(Config { keep_alive: Some(Duration::MAX), ..config(1, 2) }).unwrap();
    // Let the workers reach their idle path before the first job.
    std::thread::sleep(Duration::from_millis(if cfg!(miri) { 1 } else { 50 }));
    assert_eq!(wait(&spawn(&pool, || 1)), Ok(1));
    let (done_tx, done) = mpsc::channel();
    std::thread::spawn(move || done_tx.send(pool.shutdown(Some(Duration::MAX))).unwrap());
    assert!(done.recv_timeout(LONG).expect("the shutdown hung"));
}

/// CPU time of the calling thread so far, in clock ticks (user + system).
#[cfg(target_os = "linux")]
fn thread_cpu_ticks() -> u64 {
    let stat = std::fs::read_to_string("/proc/thread-self/stat").unwrap();
    // The fields after the name (which may hold spaces): the state is field 3, `utime` 14, `stime` 15.
    let fields: Vec<&str> = stat.rsplit_once(')').unwrap().1.split_whitespace().collect();
    fields[11].parse::<u64>().unwrap() + fields[12].parse::<u64>().unwrap()
}

/// With a zero `keep_alive`, an idle worker that may not leave (the core thread) sleeps: it must not come back at once to ask
/// again, for ever. The source reads the worker's CPU time in its stop hook; here the worker's last job does.
#[cfg(target_os = "linux")]
#[test]
#[cfg_attr(miri, ignore = "reads /proc")]
fn zero_keep_alive_does_not_spin() {
    let pool = BlockingPool::<Call>::start(Config { keep_alive: Some(Duration::ZERO), ..config(1, 1) }).unwrap();
    assert_eq!(wait(&spawn(&pool, || 1)), Ok(1));
    std::thread::sleep(Duration::from_millis(500));
    // A spinning worker would have used about 500 ms: 50 ticks at the usual 100 per second.
    let ticks = wait(&spawn(&pool, thread_cpu_ticks)).unwrap();
    assert!(ticks < 20, "the idle worker used {ticks} clock ticks of CPU");
}

/// A thread name the system cannot take is an error from `start`, not a panic.
#[test]
fn thread_name_with_nul_is_an_error() {
    let err = BlockingPool::<Call>::start(Config { thread_name: "gk\0blocking".into(), ..config(1, 1) }).unwrap_err();
    assert_eq!(err.kind(), std::io::ErrorKind::InvalidInput);
}

/// The limits of the configuration: no thread at all becomes one, and a core above the limit is the limit.
#[test]
fn the_configuration_is_brought_within_its_limits() {
    let pool = pool(0, 0);
    assert_eq!(wait(&spawn(&pool, || 1)), Ok(1));
    let (release, held) = hold(&pool);
    assert_eq!(pool.stats().threads, 1);
    release.send(()).unwrap();
    assert_eq!(wait(&held), Ok(true));
    let pool = self::pool(5, 2);
    assert_eq!(pool.stats().threads, 2);
}

// ===== shutdown =====

/// The only worker is held by a gate job. Behind it, one ordinary job and one mandatory job are queued. Shutdown lets the gate
/// finish, runs the mandatory job, and drops the ordinary one.
#[test]
fn shutdown_drops_queued_jobs_and_runs_mandatory_ones() {
    let pool = fixed(1);
    // Shutdown must find the gate running: a gate still queued would be dropped unrun.
    let (release, held) = hold(&pool);
    let ordinary = spawn(&pool, || "ordinary");
    let mandatory = spawn_with(&pool, true, || "mandatory");

    let releaser = std::thread::spawn(move || {
        std::thread::sleep(Duration::from_millis(if cfg!(miri) { 1 } else { 50 }));
        release.send(()).unwrap();
    });
    assert!(pool.shutdown(Some(LONG)));
    releaser.join().unwrap();

    assert_eq!(wait(&held), Ok(true));
    assert_eq!(wait(&mandatory), Ok("mandatory"));
    assert_eq!(wait(&ordinary), Err(Cancelled));
    assert!(pool.is_shutdown());
    assert_eq!(pool.stats(), fixed_stats(0, 0));
}

fn fixed_stats(threads: usize, queued: usize) -> Stats {
    let mut stats = fixed(1).stats();
    (stats.threads, stats.idle_threads, stats.searching_threads, stats.queued) = (threads, 0, 0, queued);
    stats
}

/// A mandatory job queued before the shutdown still runs when the same thread spawns again after the shutdown began: the late
/// spawn drops only itself. And a shutdown that does not wait says so.
#[test]
fn spawn_after_shutdown_keeps_earlier_mandatory_jobs() {
    let pool = fixed(1);
    let (release, held) = hold(&pool);
    let mandatory = spawn_with(&pool, true, || "mandatory");
    // Begins the shutdown without waiting: the only worker is held by the gate.
    assert!(!pool.shutdown(Some(Duration::ZERO)));
    assert!(pool.is_shutdown());
    let late = spawn(&pool, || "late");
    release.send(()).unwrap();

    assert_eq!(wait(&held), Ok(true));
    assert_eq!(wait(&mandatory), Ok("mandatory"));
    assert_eq!(wait(&late), Err(Cancelled));
    assert!(pool.shutdown(Some(LONG)), "a second shutdown waits for the threads");
}

/// A job spawned after the shutdown ended is dropped, not run: on the spawning thread, since no worker is left. A mandatory one too.
#[test]
fn spawn_after_shutdown_is_dropped() {
    let pool = fixed(1);
    assert!(!pool.is_shutdown());
    assert!(pool.shutdown(Some(LONG)));
    assert_eq!(spawn(&pool, || 1).try_recv(), Ok(Err(Cancelled)));
    assert_eq!(spawn_with(&pool, true, || 1).try_recv(), Ok(Err(Cancelled)));
    assert_eq!(pool.stats().queued, 0);
}

/// The pool's drop is a shutdown that does not wait: the running job finishes, and what is queued behind it is dropped.
#[test]
fn the_pools_drop_shuts_it_down() {
    let pool = fixed(1);
    let (release, held) = hold(&pool);
    let queued = spawn(&pool, || 1);
    drop(pool);
    release.send(()).unwrap();
    assert_eq!(wait(&held), Ok(true));
    assert_eq!(wait(&queued), Err(Cancelled));
}

/// A job on one pool can shut down another pool and wait for it. Its own pool it can shut down, but not wait for.
#[test]
fn shutdown_from_a_worker() {
    let outer = Arc::new(fixed(1));
    let waited = spawn(&outer, || fixed(1).shutdown(Some(LONG)));
    assert_eq!(wait(&waited), Ok(true));
    let own = outer.clone();
    let waited = spawn(&outer, move || own.shutdown(Some(LONG)));
    assert_eq!(wait(&waited), Ok(false));
    assert!(outer.shutdown(Some(LONG)));
}

/// Several threads spawn in bursts on a pool that grows and, in the pauses, shrinks on a short keep-alive, then the pool shuts
/// down; many rounds. Every job's output arrives, and every thread leaves. (Under miri: fewer and smaller rounds, with its
/// scheduling and weak memory, over several seeds.)
#[test]
fn elastic_pool_stress() {
    let (rounds, bursts, jobs) = if cfg!(miri) { (1, 2, 4u64) } else { (40, 40, 20u64) };
    for round in 0..rounds {
        let pool = Arc::new(BlockingPool::<Call>::start(Config { keep_alive: Some(Duration::from_millis(1)), ..config(1, 4) }).unwrap());
        let producers: Vec<_> = (0..3)
            .map(|_| {
                let pool = pool.clone();
                std::thread::spawn(move || {
                    let mut sum = 0;
                    for burst in 0..bursts {
                        let outcomes: Vec<_> = (0..jobs)
                            .map(|i| {
                                spawn(&pool, move || {
                                    if i % 7 == 0 {
                                        std::thread::sleep(Duration::from_micros(200));
                                    }
                                    i
                                })
                            })
                            .collect();
                        sum += outcomes.iter().map(|outcome| wait(outcome).unwrap()).sum::<u64>();
                        // Idle for longer than the keep-alive now and then, so threads leave.
                        if burst % 10 == 0 {
                            std::thread::sleep(Duration::from_millis(3));
                        }
                    }
                    sum
                })
            })
            .collect();
        for p in producers {
            assert_eq!(p.join().unwrap(), bursts * (0..jobs).sum::<u64>(), "round {round}");
        }
        assert!(pool.shutdown(Some(LONG)), "round {round}");
        assert_eq!(pool.stats().threads, 0, "round {round}");
    }
}

/// Threads spawn while the pool shuts down: every job runs or is dropped, none is left in a lane and none is lost.
#[test]
fn spawns_that_race_the_shutdown_run_or_are_dropped() {
    for round in 0..if cfg!(miri) { 2 } else { 200 } {
        let pool = Arc::new(pool(1, 4));
        let jobs = if cfg!(miri) { 5 } else { 50 };
        let producers: Vec<_> = (0..3)
            .map(|_| {
                let pool = pool.clone();
                std::thread::spawn(move || (0..jobs).map(|i| spawn_with(&pool, i % 2 == 0, || ())).collect::<Vec<_>>())
            })
            .collect();
        assert!(pool.shutdown(Some(LONG)), "round {round}");
        for producer in producers {
            for outcome in producer.join().unwrap() {
                // Decided by now: the threads are gone, and a job that came later was dropped by its own spawn.
                assert!(outcome.try_recv().is_ok(), "round {round}: a job is neither run nor dropped");
            }
        }
        assert_eq!(pool.stats(), fixed_stats(0, 0), "round {round}");
    }
}

// The panic of a job is the job's own to catch: this one does, as snap's task does.
#[test]
fn a_job_that_catches_its_panic_reports_it() {
    let pool = fixed(1);
    let outcome = spawn(&pool, || catch_unwind(AssertUnwindSafe(|| panic!("boom"))).is_err());
    assert_eq!(wait(&outcome), Ok(true));
}
