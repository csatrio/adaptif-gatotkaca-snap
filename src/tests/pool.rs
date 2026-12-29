use std::sync::atomic::{AtomicUsize, Ordering::SeqCst};
use std::sync::mpsc::{Receiver, Sender, channel};
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::{Duration, Instant};

use super::executor::{eventually, in_time};
use crate::pool::{Job, Pool, Refused};
use crate::sync::lock;

/// What became of the jobs.
#[derive(Default)]
struct Counts {
    run: AtomicUsize,
    mandatory_run: AtomicUsize,
    dropped: AtomicUsize,
    at_once: AtomicUsize,
    most_at_once: AtomicUsize,
}

struct Counted {
    counts: Arc<Counts>,
    work: Option<Box<dyn FnOnce() + Send>>,
    mandatory: bool,
}

impl Counted {
    fn new(counts: &Arc<Counts>, mandatory: bool, work: impl FnOnce() + Send + 'static) -> Self {
        Self { counts: counts.clone(), work: Some(Box::new(work)), mandatory }
    }
}

impl Job for Counted {
    fn run(mut self) {
        let work = self.work.take().expect("it is run once");
        self.counts.run.fetch_add(1, SeqCst);
        self.counts.mandatory_run.fetch_add(self.mandatory.into(), SeqCst);
        let at_once = self.counts.at_once.fetch_add(1, SeqCst) + 1;
        self.counts.most_at_once.fetch_max(at_once, SeqCst);
        work();
        self.counts.at_once.fetch_sub(1, SeqCst);
    }

    fn is_mandatory(&self) -> bool {
        self.mandatory
    }
}

impl Drop for Counted {
    fn drop(&mut self) {
        self.counts.dropped.fetch_add(self.work.is_some().into(), SeqCst);
    }
}

fn start(pool: &Pool<Counted>, job: Counted) {
    assert!(pool.start(job, true).is_ok(), "the system refuses a thread");
}

/// A job that says when it runs, and stays until it is released.
fn held(counts: &Arc<Counts>) -> (Counted, Receiver<()>, Sender<()>) {
    let ((runs, is_running), (release, released)) = (channel(), channel());
    let job = Counted::new(counts, false, move || {
        let _ = runs.send(());
        let _ = released.recv();
    });
    (job, is_running, release)
}

#[test]
fn threads_are_used_again_and_leave_but_for_one() {
    in_time(|| {
        let (mut pool, counts) = (Pool::new("test", 8), Arc::default());
        pool.warm_up().expect("a thread");
        // From the start, awake or not.
        assert_eq!(pool.threads(), (1, 1));
        let names = Arc::<Mutex<Vec<_>>>::default();
        for _ in 0..50 {
            eventually("it is idle", || pool.threads() == (1, 1));
            let names = names.clone();
            start(&pool, Counted::new(&counts, false, move || lock(&names).push(thread::current().name().map(str::to_owned))));
        }
        eventually("all were run", || lock(&names).len() == 50);
        assert!(lock(&names).iter().all(|name| name.as_deref() == Some("test-0")), "by the first thread");
        // As many as there are jobs at once, and no more than the limit.
        let running: Vec<_> = (0..12)
            .map(|_| {
                let (job, is_running, release) = held(&counts);
                start(&pool, job);
                (is_running, release)
            })
            .collect();
        running[..8].iter().for_each(|(is_running, _)| is_running.recv().expect("it runs"));
        assert_eq!(pool.threads(), (8, 0));
        drop(running);
        eventually("they leave", || pool.threads() == (1, 1));
        assert_eq!((counts.run.load(SeqCst), counts.most_at_once.load(SeqCst)), (62, 8));
    });
}

#[test]
fn a_shutdown_runs_what_is_mandatory_cancels_the_rest_and_waits() {
    in_time(|| {
        let (pool, counts) = (Pool::new("test", 1), Arc::default());
        let (job, is_running, release) = held(&counts);
        start(&pool, job);
        is_running.recv().expect("it runs");
        for number in 0..10 {
            start(&pool, Counted::new(&counts, number % 2 == 0, || ()));
        }
        // It holds its thread: nobody waits longer than asked.
        let begin = Instant::now();
        pool.shutdown(Duration::from_millis(20));
        assert!(begin.elapsed() >= Duration::from_millis(20));
        assert_eq!((counts.run.load(SeqCst), counts.dropped.load(SeqCst)), (1, 5));
        start(&pool, Counted::new(&counts, true, || ()));
        assert_eq!(counts.dropped.load(SeqCst), 6, "it comes too late");
        drop(release);
        pool.shutdown(Duration::from_secs(20));
        assert_eq!((counts.run.load(SeqCst), counts.dropped.load(SeqCst), pool.threads().0), (6, 6, 0));
    });
}

#[test]
fn a_thread_of_the_pool_shuts_it_down_without_waiting_for_itself() {
    in_time(|| {
        let (pool, counts) = (Arc::new(Pool::new("test", 2)), Arc::default());
        let (done, is_done) = channel();
        let inner = pool.clone();
        start(
            &pool,
            Counted::new(&counts, false, move || {
                let begin = Instant::now();
                inner.shutdown(Duration::from_secs(15));
                let _ = done.send(begin.elapsed());
            }),
        );
        assert!(is_done.recv().expect("it ends") < Duration::from_secs(10));
        eventually("it leaves", || pool.threads().0 == 0);
    });
}

#[test]
fn a_job_that_panics_leaves_its_thread_to_the_next() {
    in_time(|| {
        let (pool, counts) = (Pool::new("test", 1), Arc::default());
        let (sender, receiver) = channel();
        start(&pool, Counted::new(&counts, false, || panic!("told by the test")));
        start(
            &pool,
            Counted::new(&counts, false, move || {
                let _ = sender.send(thread::current().name() == Some("test-0"));
            }),
        );
        assert_eq!(receiver.recv(), Ok(true));
    });
}

/// With a job in the only thread, the next one waits for it, or comes back.
#[test]
fn a_job_whose_thread_is_refused_comes_back_or_waits() {
    in_time(|| {
        let (mut pool, counts) = (Pool::new("test", 8), Arc::default());
        pool.limit_given(0);
        let Err(Refused { error, jobs }) = pool.start(Counted::new(&counts, false, || ()), true) else { panic!("there is no thread") };
        assert_eq!((jobs.len(), error.to_string()), (1, "no thread for the test".to_owned()));
        assert!(pool.warm_up().is_err());
        pool.limit_given(1);
        let (job, is_running, release) = held(&counts);
        start(&pool, job);
        is_running.recv().expect("it runs");
        assert!(pool.start(Counted::new(&counts, false, || ()), false).is_err_and(|refused| refused.jobs.len() == 1));
        start(&pool, Counted::new(&counts, false, || ()));
        assert_eq!(counts.run.load(SeqCst), 1);
        drop(release);
        eventually("the one that waits is run", || counts.run.load(SeqCst) == 2);
        assert_eq!(pool.threads().0, 1);
    });
}

/// Several threads bring jobs while the system gives and refuses threads, idle ones leave, and the pool is closed at any moment. Each job is run
/// once, or dropped, and none is forgotten.
#[test]
fn every_job_is_run_or_dropped() {
    in_time(|| {
        for round in 0..300_usize {
            let (pool, counts) = (Pool::new("test", 1 + round % 4), Arc::<Counts>::default());
            thread::scope(|scope| {
                for number in 0..3 {
                    let (pool, counts) = (&pool, &counts);
                    scope.spawn(move || {
                        for step in 0..40 {
                            if step % 7 == number {
                                pool.limit_given((round + step) % 5);
                            }
                            let pause = (step + number) % 5 == 0;
                            let work = move || {
                                if pause {
                                    thread::sleep(Duration::from_micros(30))
                                }
                            };
                            // What comes back is dropped here.
                            drop(pool.start(Counted::new(counts, step % 3 == 0, work), step % 2 == 0));
                        }
                    });
                }
                if round % 3 == 0 {
                    thread::sleep(Duration::from_micros(10 * round as u64));
                    pool.shutdown(Duration::ZERO);
                }
            });
            if round % 3 != 0 {
                eventually("nothing waits", || counts.run.load(SeqCst) + counts.dropped.load(SeqCst) == 120);
            }
            pool.shutdown(Duration::from_secs(15));
            assert_eq!(pool.threads().0, 0);
            assert_eq!(counts.run.load(SeqCst) + counts.dropped.load(SeqCst), 120, "round {round}");
            assert!(counts.most_at_once.load(SeqCst) <= 1 + round % 4);
        }
    });
}
