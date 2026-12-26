//! The sleepers of a scheduler with its own threads. New, as the type is; what races is in `pool-loom/tests/models/sleepers.rs`.

use std::sync::atomic::{AtomicUsize, Ordering::SeqCst};
use std::sync::{Arc, Barrier};
use std::thread;

use adaptif_gatotkaca_snap_pool::Sleepers;

fn counts(sleepers: &Sleepers) -> (usize, usize, usize) {
    let state = sleepers.state();
    (state.unparked(), state.searching(), state.sleeping())
}

#[test]
fn every_worker_is_awake_at_first_and_nobody_is_woken() {
    let sleepers = Sleepers::new(3);
    assert_eq!(counts(&sleepers), (3, 0, 0));
    assert_eq!(sleepers.notify_one(), None);
}

#[test]
fn at_most_half_of_the_awake_workers_search() {
    let sleepers = Sleepers::new(4);
    assert!(sleepers.try_start_searching());
    assert!(sleepers.try_start_searching());
    assert!(!sleepers.try_start_searching());
    // Two go to sleep, one of them a searcher: of the two that are left, one may search, and one does.
    assert_eq!(sleepers.sleep(0, true, || false), None);
    assert_eq!(sleepers.sleep(1, false, || false), None);
    assert_eq!(counts(&sleepers), (2, 1, 2));
    assert!(!sleepers.try_start_searching());
    // The only one awake may always search.
    let alone = Sleepers::new(1);
    assert!(alone.try_start_searching());
}

#[test]
fn a_job_wakes_the_lowest_sleeper_as_a_searcher_and_no_second_one() {
    let sleepers = Sleepers::new(3);
    assert_eq!(sleepers.sleep(2, false, || false), None);
    assert_eq!(sleepers.sleep(1, false, || false), None);
    assert!(!sleepers.is_notified(1));
    assert_eq!(sleepers.notify_one(), Some(1));
    assert!(sleepers.is_notified(1) && !sleepers.is_notified(2));
    assert_eq!(counts(&sleepers), (2, 1, 1));
    // It searches: the next job is left to it.
    assert_eq!(sleepers.notify_one(), None);
    assert!(sleepers.wake_up(1));
    // It finds the job, and more: the next sleeper is woken.
    assert_eq!(sleepers.stop_searching(|| true), Some(2));
    assert_eq!(counts(&sleepers), (3, 1, 0));
    assert_eq!(sleepers.stop_searching(|| true), None);
    assert_eq!(counts(&sleepers), (3, 0, 0));
}

#[test]
fn the_last_searcher_asks_for_work_before_it_sleeps_and_may_wake_itself() {
    let sleepers = Sleepers::new(2);
    assert!(sleepers.try_start_searching());
    let mut asked = false;
    assert_eq!(sleepers.sleep(0, true, || std::mem::replace(&mut asked, true)), None);
    assert!(asked);
    assert!(sleepers.try_start_searching());
    assert_eq!(sleepers.sleep(1, true, || true), Some(0));
    assert_eq!(counts(&sleepers), (1, 1, 1));
    // While another one searches, a worker that goes to sleep does not ask.
    assert_eq!(sleepers.stop_searching(|| false), None);
    assert!(sleepers.try_start_searching());
    let other = Sleepers::new(4);
    assert!(other.try_start_searching());
    assert_eq!(other.sleep(3, false, || unreachable!("a searcher is left")), None);
}

#[test]
fn a_worker_that_gets_up_by_itself_is_awake_and_does_not_search() {
    let sleepers = Sleepers::new(2);
    assert_eq!(sleepers.sleep(0, false, || false), None);
    assert!(!sleepers.wake_up(0));
    assert_eq!(counts(&sleepers), (2, 0, 0));
    assert_eq!(sleepers.notify_one(), None);
}

/// Workers sleep and get up by themselves while producers wake them: at rest every worker is counted once.
#[test]
fn sleeping_waking_and_getting_up_at_once_keep_the_counts() {
    const WORKERS: usize = 3;
    let rounds = if cfg!(miri) { 20 } else { 2000 };
    let sleepers = Arc::new(Sleepers::new(WORKERS));
    let wakes = Arc::new(AtomicUsize::new(0));
    let start = Arc::new(Barrier::new(WORKERS + 2));
    let workers: Vec<_> = (0..WORKERS)
        .map(|worker| {
            let (sleepers, start) = (sleepers.clone(), start.clone());
            thread::spawn(move || {
                start.wait();
                let mut searches = 0;
                for round in 0..rounds {
                    let searching = round % 2 == 0 && sleepers.try_start_searching();
                    let _ = sleepers.sleep(worker, searching, || false);
                    thread::yield_now();
                    if sleepers.wake_up(worker) {
                        searches += 1;
                        let _ = sleepers.stop_searching(|| false);
                    }
                }
                searches
            })
        })
        .collect();
    let producers: Vec<_> = (0..2)
        .map(|_| {
            let (sleepers, wakes, start) = (sleepers.clone(), wakes.clone(), start.clone());
            thread::spawn(move || {
                start.wait();
                for _ in 0..rounds {
                    wakes.fetch_add(usize::from(sleepers.notify_one().is_some()), SeqCst);
                    thread::yield_now();
                }
            })
        })
        .collect();
    let claimed: usize = workers.into_iter().map(|worker| worker.join().unwrap()).sum();
    producers.into_iter().for_each(|producer| producer.join().unwrap());
    assert_eq!(claimed, wakes.load(SeqCst));
    assert_eq!(counts(&sleepers), (WORKERS, 0, 0));
}
