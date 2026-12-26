//! The worker loop of the blocking pool (from `adaptif-gatotkaca-threadpool`, `tests/loom/blocking/loom_tests.rs`): no wake-up is
//! lost, no job is stranded at the shutdown, and the counts add up when every worker has left.
//!
//! These models start whole pools, so they are larger than the others, and run with two preemptions as in the source.

use std::sync::atomic::Ordering::SeqCst;

use snap_pool_loom::{
    blocking::{Config, Job, Producer, Shared},
    idle::SHUTDOWN,
    lanes::RingQueue,
    sync::{Arc, AtomicUsize, Parker, Unparker, thread},
};

use crate::model_with;

type Pool<J> = Arc<Shared<J, RingQueue<J>>>;

fn model(f: impl Fn() + Sync + Send + 'static) {
    model_with(2, f);
}

/// A lane of the calling thread on `pool`.
fn producer<J: Job>(pool: &Pool<J>) -> Producer<J, RingQueue<J>> {
    Shared::producer(pool)
}

struct TestJob {
    ran: Arc<AtomicUsize>,
    canceled: Arc<AtomicUsize>,
    notify: Option<Unparker>,
    mandatory: bool,
    finished: bool,
}

impl TestJob {
    fn new(ran: &Arc<AtomicUsize>, canceled: &Arc<AtomicUsize>, notify: &Parker, mandatory: bool) -> Self {
        Self { ran: ran.clone(), canceled: canceled.clone(), notify: Some(notify.unparker()), mandatory, finished: false }
    }
}

impl Job for TestJob {
    fn run(mut self) {
        self.ran.fetch_add(1, SeqCst);
        self.finished = true;
        if let Some(t) = self.notify.take() {
            t.unpark();
        }
    }

    fn is_mandatory(&self) -> bool {
        self.mandatory
    }
}

impl Drop for TestJob {
    fn drop(&mut self) {
        if !self.finished {
            self.canceled.fetch_add(1, SeqCst);
            if let Some(t) = self.notify.take() {
                t.unpark();
            }
        }
    }
}

/// A fixed pool of `threads` workers on rings of 2 jobs, no keep-alive.
fn pool(threads: usize) -> Pool<TestJob> {
    elastic_pool(threads, threads)
}

/// A pool of `core` workers that grows to `max`, on rings of 2 jobs, no keep-alive.
fn elastic_pool<J: Job>(core: usize, max: usize) -> Pool<J> {
    pool_with(core, max, None)
}

/// A pool of one core worker and one more, both started idle, with a zero keep-alive: loom has
/// no clock, so each worker asks to leave once, as it parks (and may, if the other one sleeps).
fn keep_alive_pool() -> Pool<TestJob> {
    let handle = pool_with(1, 2, Some(std::time::Duration::ZERO));
    assert!(Shared::model_start_worker(&handle));
    handle
}

fn pool_with<J: Job>(core: usize, max: usize, keep_alive: Option<std::time::Duration>) -> Pool<J> {
    let config = Config { core_threads: core, max_threads: max, keep_alive, thread_name: "loom-blocking".into() };
    Shared::start(RingQueue::new(2), config).unwrap()
}

/// After a `shutdown` that returned `true`: no worker is counted in any way, and nothing is
/// queued. A count taken or given back once too often shows here.
fn assert_all_left<J: Job>(handle: &Pool<J>) {
    let (state, queued) = handle.snapshot();
    assert_eq!((state.0, queued), (SHUTDOWN, 0), "{state:?}");
}

/// A job pushed while the only worker is starting, searching or parking gets run.
#[test]
fn no_lost_wakeup() {
    model(|| {
        let (ran, canceled) = (Arc::new(AtomicUsize::new(0)), Arc::new(AtomicUsize::new(0)));
        let done = Parker::new();
        let handle = pool(1);
        let lane = producer(&handle);
        lane.schedule(TestJob::new(&ran, &canceled, &done, false));
        while ran.load(SeqCst) == 0 {
            done.park(None);
        }
        assert!(handle.shutdown(None));
        assert_all_left(&handle);
        assert_eq!((ran.load(SeqCst), canceled.load(SeqCst)), (1, 0));
    });
}

/// Two jobs, two workers: both run (the last searcher hands over to the next worker).
#[test]
fn two_workers_two_jobs() {
    model(|| {
        let (ran, canceled) = (Arc::new(AtomicUsize::new(0)), Arc::new(AtomicUsize::new(0)));
        let done = Parker::new();
        let handle = pool(2);
        let lane = producer(&handle);
        lane.schedule(TestJob::new(&ran, &canceled, &done, false));
        lane.schedule(TestJob::new(&ran, &canceled, &done, false));
        while ran.load(SeqCst) < 2 {
            done.park(None);
        }
        assert!(handle.shutdown(None));
        assert_all_left(&handle);
        assert_eq!(canceled.load(SeqCst), 0);
    });
}

/// The only worker takes a job while nobody sleeps, so it starts a second worker (a slot claimed,
/// its handle stored by the spawner) while the shutdown begins: both jobs run, and `shutdown`
/// joins every thread, the one being started included (loom fails a model that leaves a thread
/// running).
#[test]
fn growth_races_shutdown() {
    model(|| {
        let (ran, canceled) = (Arc::new(AtomicUsize::new(0)), Arc::new(AtomicUsize::new(0)));
        let done = Parker::new();
        let handle = elastic_pool(1, 2);
        let lane = producer(&handle);
        lane.schedule(TestJob::new(&ran, &canceled, &done, true));
        lane.schedule(TestJob::new(&ran, &canceled, &done, true));
        assert!(handle.shutdown(None));
        assert_all_left(&handle);
        // Mandatory jobs queued before the shutdown run.
        assert_eq!((ran.load(SeqCst), canceled.load(SeqCst)), (2, 0));
    });
}

/// A job that first waits for another job's flag (if `after`), then sets its own (if `set`).
struct ChainJob {
    after: Option<(Arc<AtomicUsize>, Parker)>,
    set: Option<(Arc<AtomicUsize>, Unparker)>,
    ran: Arc<AtomicUsize>,
    done: Unparker,
}

impl Job for ChainJob {
    fn run(self) {
        if let Some((flag, parker)) = &self.after {
            while flag.load(SeqCst) == 0 {
                parker.park(None);
            }
        }
        if let Some((flag, waiter)) = &self.set {
            flag.store(1, SeqCst);
            waiter.unpark();
        }
        self.ran.fetch_add(1, SeqCst);
        self.done.unpark();
    }

    fn is_mandatory(&self) -> bool {
        false
    }
}

/// A worker that ran a job and does not become a searcher (the other worker searches) parks
/// while that searcher takes a job that blocks: the job queued behind it must still wake the
/// parking worker. Here the first job waits for the second, so a stranded job is a loom deadlock.
#[test]
fn parking_non_searcher_sees_the_job_left_behind() {
    model(|| {
        let ran = Arc::new(AtomicUsize::new(0));
        let done = Parker::new();
        let handle = elastic_pool::<ChainJob>(2, 2);
        let lane = producer(&handle);
        // One worker runs this and is no longer a searcher.
        lane.schedule(ChainJob { after: None, set: None, ran: ran.clone(), done: done.unparker() });
        while ran.load(SeqCst) < 1 {
            done.park(None);
        }
        let flag = Arc::new(AtomicUsize::new(0));
        let blocked = Parker::new();
        let wake_blocked = blocked.unparker();
        lane.schedule(ChainJob { after: Some((flag.clone(), blocked)), set: None, ran: ran.clone(), done: done.unparker() });
        lane.schedule(ChainJob { after: None, set: Some((flag, wake_blocked)), ran: ran.clone(), done: done.unparker() });
        while ran.load(SeqCst) < 3 {
            done.park(None);
        }
        assert!(handle.shutdown(None));
        assert_all_left(&handle);
    });
}

/// A worker that left the live count on keep-alive just as the shutdown began, and was claimed by
/// the sweep, takes its live count back after the last worker left (and woke the thread in
/// `shutdown`), then leaves again: `shutdown` must still be woken (a lost wake-up is a loom
/// deadlock).
#[test]
fn shutdown_waits_for_a_late_leaver() {
    model(|| {
        let handle = pool(1);
        let late = {
            let handle = handle.clone();
            thread::spawn(move || handle.model_late_leaver())
        };
        assert!(handle.shutdown(None));
        late.join().unwrap();
        assert_all_left(&handle);
    });
}

/// A push races a worker leaving on keep-alive: the waker may claim the leaver (which takes its
/// live count back), or wake the other worker, which then starts a new one and may have to wait
/// for the leaver's slot (or give up, if the leaver came back). The job runs, and the counts
/// still add up at the shutdown (a wrong count is a loom deadlock there).
#[test]
fn keep_alive_leave_races_push() {
    model(|| {
        let (ran, canceled) = (Arc::new(AtomicUsize::new(0)), Arc::new(AtomicUsize::new(0)));
        let done = Parker::new();
        let handle = keep_alive_pool();
        let lane = producer(&handle);
        lane.schedule(TestJob::new(&ran, &canceled, &done, false));
        while ran.load(SeqCst) == 0 {
            done.park(None);
        }
        assert!(handle.shutdown(None));
        assert_all_left(&handle);
        assert_eq!((ran.load(SeqCst), canceled.load(SeqCst)), (1, 0));
    });
}

/// The shutdown races a worker leaving on keep-alive: the sweep may claim the leaver after it
/// left the live count, so it comes back and leaves again, perhaps as the last one. `shutdown`
/// returns, with every thread joined (loom fails a model that leaves a thread running).
#[test]
fn keep_alive_leave_races_shutdown() {
    model(|| {
        let handle = keep_alive_pool();
        assert!(handle.shutdown(None));
        assert_all_left(&handle);
    });
}

/// A push racing the shutdown: the job runs (pushed before, mandatory) or is canceled (pushed
/// after), and is never left in the queue.
#[test]
fn shutdown_races_push() {
    model(|| {
        let (ran, canceled) = (Arc::new(AtomicUsize::new(0)), Arc::new(AtomicUsize::new(0)));
        let handle = pool(1);
        let producer = {
            let (handle, ran, canceled) = (handle.clone(), ran.clone(), canceled.clone());
            thread::spawn(move || {
                // Nobody waits on this one: the outcome is checked after the shutdown.
                let unused = Parker::new();
                producer(&handle).schedule(TestJob::new(&ran, &canceled, &unused, true));
            })
        };
        assert!(handle.shutdown(None));
        producer.join().unwrap();
        assert_all_left(&handle);
        // `handle` is alive: a job left queued would not have been dropped yet.
        assert_eq!(ran.load(SeqCst) + canceled.load(SeqCst), 1);
    });
}

/// A mandatory job queued before the shutdown runs, even when its handle pushes again while the
/// shutdown begins; the later job runs or is cancelled, and is never left in the queue.
#[test]
fn shutdown_keeps_earlier_mandatory_job() {
    model(|| {
        let (ran_m, canceled_m) = (Arc::new(AtomicUsize::new(0)), Arc::new(AtomicUsize::new(0)));
        let (ran_l, canceled_l) = (Arc::new(AtomicUsize::new(0)), Arc::new(AtomicUsize::new(0)));
        // Nobody waits on these: the outcome is checked after the shutdown.
        let unused = Parker::new();
        let handle = pool(1);
        let lane = producer(&handle);
        lane.schedule(TestJob::new(&ran_m, &canceled_m, &unused, true));
        let shutter = {
            let handle = handle.clone();
            thread::spawn(move || assert!(handle.shutdown(None)))
        };
        lane.schedule(TestJob::new(&ran_l, &canceled_l, &unused, false));
        shutter.join().unwrap();
        assert_all_left(&handle);
        assert_eq!((ran_m.load(SeqCst), canceled_m.load(SeqCst)), (1, 0));
        assert_eq!(ran_l.load(SeqCst) + canceled_l.load(SeqCst), 1);
    });
}
