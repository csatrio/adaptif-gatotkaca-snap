//! The sleepers of a scheduler with its own threads (`pool/src/sleepers.rs`): the wake protocol of the blocking pool, over a fixed
//! set of workers. The job is a flag, the wake an index that is given back.

use std::sync::atomic::Ordering::SeqCst;

use snap_pool_loom::{
    sleepers::Sleepers,
    sync::{Arc, AtomicBool, thread},
};

use crate::model;

/// The one worker searched, found nothing and goes to sleep, while a producer queues a job. The producer relied on the searcher,
/// or the worker's question saw the job: one of the two wakes the worker, and only one.
fn a_job_meets_the_last_worker_on_its_way_to_sleep(asks: bool) {
    model(move || {
        let sleepers = Arc::new(Sleepers::new(1));
        assert!(sleepers.try_start_searching());
        let job = Arc::new(AtomicBool::new(false));
        let producer = {
            let (sleepers, job) = (sleepers.clone(), job.clone());
            thread::spawn(move || {
                job.store(true, SeqCst);
                sleepers.notify_one()
            })
        };
        let by_itself = sleepers.sleep(0, true, || asks && job.load(SeqCst));
        let by_producer = producer.join().unwrap();
        assert!(by_itself.is_some() || by_producer.is_some(), "job left to a worker that sleeps");
        assert!(by_itself.is_none() || by_producer.is_none(), "woken twice");
        // The wake counted it as awake and searching.
        assert!(sleepers.wake_up(0));
        let state = sleepers.state();
        assert_eq!((state.unparked(), state.searching()), (1, 1));
    });
}

#[test]
fn a_job_queued_while_the_last_worker_goes_to_sleep_wakes_it() {
    a_job_meets_the_last_worker_on_its_way_to_sleep(true);
}

/// The model catches a worker that sleeps without looking at the queues again.
#[test]
#[should_panic(expected = "job left to a worker that sleeps")]
fn a_job_is_left_if_the_worker_does_not_ask_before_it_sleeps() {
    a_job_meets_the_last_worker_on_its_way_to_sleep(false);
}

/// A worker that did not search goes to sleep while the only searcher finds a job and a second job is queued behind it: the
/// searcher's wake may come before the worker is counted as sleeping, so the worker asks too.
#[test]
fn a_worker_that_did_not_search_sees_the_job_left_behind() {
    model(|| {
        let sleepers = Arc::new(Sleepers::new(2));
        assert!(sleepers.try_start_searching());
        // Queued while worker 1 searched: its producer woke nobody.
        let job = Arc::new(AtomicBool::new(true));
        let searcher = {
            let (sleepers, job) = (sleepers.clone(), job.clone());
            // Worker 1 takes one job; the other is still queued.
            thread::spawn(move || sleepers.stop_searching(|| job.load(SeqCst)))
        };
        let by_itself = sleepers.sleep(0, false, || job.load(SeqCst));
        let by_searcher = searcher.join().unwrap();
        assert!(by_itself == Some(0) || by_searcher == Some(0), "job left behind a searcher that is gone");
        assert!(by_itself.is_none() || by_searcher.is_none(), "woken twice");
    });
}

/// The last searcher finds a job while a producer queues another: the producer relied on it, or its question sees the job. One of
/// them wakes the worker that sleeps.
fn the_last_searcher_finds_work_while_more_comes(asks: bool) {
    model(move || {
        let sleepers = Arc::new(Sleepers::new(2));
        assert_eq!(sleepers.sleep(1, false, || false), None);
        assert!(sleepers.try_start_searching());
        let job = Arc::new(AtomicBool::new(false));
        let producer = {
            let (sleepers, job) = (sleepers.clone(), job.clone());
            thread::spawn(move || {
                job.store(true, SeqCst);
                sleepers.notify_one()
            })
        };
        let by_searcher = sleepers.stop_searching(|| asks && job.load(SeqCst));
        let by_producer = producer.join().unwrap();
        assert!(by_searcher == Some(1) || by_producer == Some(1), "job left to a searcher that is gone");
        assert!(by_searcher.is_none() || by_producer.is_none(), "woken twice");
        let state = sleepers.state();
        assert_eq!((state.unparked(), state.searching()), (2, 1));
    });
}

#[test]
fn the_last_searcher_that_finds_work_wakes_the_next() {
    the_last_searcher_finds_work_while_more_comes(true);
}

/// The model catches a searcher that leaves without looking at the queues again.
#[test]
#[should_panic(expected = "job left to a searcher that is gone")]
fn a_job_is_left_if_the_last_searcher_does_not_ask() {
    the_last_searcher_finds_work_while_more_comes(false);
}

/// Two producers at once, two workers asleep: the first wake is a searcher, so the second producer wakes nobody.
#[test]
fn two_producers_wake_one_worker() {
    model(|| {
        let sleepers = Arc::new(Sleepers::new(3));
        assert_eq!(sleepers.sleep(1, false, || false), None);
        assert_eq!(sleepers.sleep(2, false, || false), None);
        let producers: Vec<_> = (0..2)
            .map(|_| {
                let sleepers = sleepers.clone();
                thread::spawn(move || sleepers.notify_one())
            })
            .collect();
        let mut woken: Vec<_> = producers.into_iter().map(|producer| producer.join().unwrap()).collect();
        woken.sort_unstable();
        assert_eq!(woken, [None, Some(1)]);
        let state = sleepers.state();
        assert_eq!((state.unparked(), state.searching()), (2, 1));
        assert!(sleepers.is_notified(1) && !sleepers.is_notified(2));
    });
}

/// A worker gets up for a reason of its own while a producer wakes a worker: whoever the producer claims, each worker is counted
/// once, and the producer finds a bit for the wake it counted.
#[test]
fn a_worker_that_gets_up_by_itself_races_a_wake() {
    model(|| {
        let sleepers = Arc::new(Sleepers::new(2));
        assert_eq!(sleepers.sleep(0, false, || false), None);
        let producer = {
            let sleepers = sleepers.clone();
            thread::spawn(move || sleepers.notify_one())
        };
        let claimed = sleepers.wake_up(0);
        let woken = producer.join().unwrap();
        // With one sleeper, the producer's wake is this worker's or nobody's.
        assert_eq!(woken.is_some(), claimed);
        let state = sleepers.state();
        assert_eq!((state.unparked(), state.searching()), (2, usize::from(claimed)));
    });
}

/// The same with two sleepers: the producer's wake goes to one of them, and the one that got up by itself is the searcher only if
/// it was the one.
#[test]
fn a_worker_that_gets_up_by_itself_races_a_wake_for_either() {
    model(|| {
        let sleepers = Arc::new(Sleepers::new(2));
        assert_eq!(sleepers.sleep(0, false, || false), None);
        assert_eq!(sleepers.sleep(1, false, || false), None);
        let producer = {
            let sleepers = sleepers.clone();
            thread::spawn(move || sleepers.notify_one())
        };
        let claimed = sleepers.wake_up(1);
        let woken = producer.join().unwrap();
        assert_eq!(woken == Some(1), claimed);
        let state = sleepers.state();
        // A sleeper is left whenever the producer looks: it always wakes one.
        match woken {
            Some(0) => assert_eq!((state.unparked(), state.searching()), (2, 1)),
            Some(1) => assert_eq!((state.unparked(), state.searching()), (1, 1)),
            other => panic!("woke {other:?}"),
        }
    });
}
