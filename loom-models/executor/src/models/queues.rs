//! The queues and the list of workers that sleep (`src/queues.rs`): adding a task against a worker that goes to sleep, against another
//! worker, and against the end.

use std::sync::Arc;

use loom::thread;

use super::rig::{Bell, Rig, check};
use crate::queues::Search;

/// A task that comes while the one worker finds nothing and goes to sleep: the worker sees it, or is woken for it.
#[test]
fn push_races_sleep() {
    check(None, || {
        let rig = Rig::new(1);
        let works = thread::spawn({
            let rig = rig.clone();
            move || rig.work(&mut Search::new(0), &Arc::default(), false).unwrap().run()
        });
        let pushes = thread::spawn({
            let rig = rig.clone();
            move || {
                assert!(rig.queues.push_shared(rig.task()));
                rig.queues.notify();
            }
        });
        works.join().unwrap();
        pushes.join().unwrap();
        assert_eq!(rig.ran(), 1);
        rig.end(1);
    });
}

/// A task that comes while a worker that sleeps is woken for nothing, and looks whether it was called: it was, or it is.
#[test]
fn push_races_a_wake_up_for_nothing() {
    check(None, || {
        let rig = Rig::new(1);
        let bell = Arc::new(Bell::default());
        let mut search = rig.asleep(0, &bell);
        std::task::Waker::from(bell.clone()).wake();
        let works = thread::spawn({
            let rig = rig.clone();
            move || rig.work(&mut search, &bell, true).unwrap().run()
        });
        let pushes = thread::spawn({
            let rig = rig.clone();
            move || {
                assert!(rig.queues.push_shared(rig.task()));
                rig.queues.notify();
            }
        });
        works.join().unwrap();
        pushes.join().unwrap();
        assert_eq!(rig.ran(), 1);
        rig.end(1);
    });
}

/// A worker takes the one task of its lane while another one steals from it: the task goes to one of them.
#[test]
fn steal_races_pop() {
    check(None, || {
        let rig = Rig::new(2);
        rig.queues.push_own(0, rig.task());
        let [own, other] = [0, 1].map(|index| {
            let rig = rig.clone();
            thread::spawn(move || rig.queues.find(&mut Search::new(index)).is_some())
        });
        let (own, other) = (own.join().unwrap(), other.join().unwrap());
        assert!(own != other, "the task goes to one of the two");
        // Not `end`: the one that found nothing still counts as searching, until it sleeps.
        rig.end_of_tasks();
    });
}

/// A task for the shared queue while the queues are closed: it is refused, or the one who closes gets it.
#[test]
fn close_races_push_shared() {
    check(None, || {
        let rig = Rig::new(1);
        let pushes = thread::spawn({
            let rig = rig.clone();
            move || rig.queues.push_shared(rig.task())
        });
        let closes = thread::spawn({
            let rig = rig.clone();
            move || rig.queues.close().len()
        });
        let (taken, left) = (pushes.join().unwrap(), closes.join().unwrap());
        assert_eq!(left, usize::from(taken), "a task that was taken is given to the one who closes");
        assert_eq!(rig.ran(), 0);
        rig.end_of_tasks();
    });
}

/// The same for a task that a worker puts into its own lane.
#[test]
fn close_races_push_own() {
    check(None, || {
        let rig = Rig::new(1);
        let pushes = thread::spawn({
            let rig = rig.clone();
            move || rig.queues.push_own(0, rig.task())
        });
        let closes = thread::spawn({
            let rig = rig.clone();
            move || drop(rig.queues.close())
        });
        pushes.join().unwrap();
        closes.join().unwrap();
        rig.end_of_tasks();
    });
}

/// The same for the task that runs next, which a poll has woken.
#[test]
fn close_races_push_next() {
    check(None, || {
        let rig = Rig::new(1);
        let pushes = thread::spawn({
            let rig = rig.clone();
            move || rig.queues.push_next(0, rig.task())
        });
        let closes = thread::spawn({
            let rig = rig.clone();
            move || drop(rig.queues.close())
        });
        pushes.join().unwrap();
        closes.join().unwrap();
        rig.end_of_tasks();
    });
}

/// The task that runs next goes to the end of the lane, as after a poll without budget, while the queues are closed.
#[test]
fn close_races_take_next() {
    check(None, || {
        let rig = Rig::new(1);
        assert!(!rig.queues.push_next(0, rig.task()));
        let takes = thread::spawn({
            let rig = rig.clone();
            move || assert!(rig.queues.take_next(0, false).is_none())
        });
        let closes = thread::spawn({
            let rig = rig.clone();
            move || drop(rig.queues.close())
        });
        takes.join().unwrap();
        closes.join().unwrap();
        rig.end_of_tasks();
    });
}

/// A worker steals, and has the tasks on their way to its lane, while the queues are closed: none arrives there afterwards.
#[test]
fn close_races_steal() {
    check(None, || {
        let rig = Rig::new(2);
        for _ in 0..3 {
            rig.queues.push_own(0, rig.task());
        }
        let steals = thread::spawn({
            let rig = rig.clone();
            move || drop(rig.queues.find(&mut Search::new(1)))
        });
        let closes = thread::spawn({
            let rig = rig.clone();
            move || drop(rig.queues.close())
        });
        steals.join().unwrap();
        closes.join().unwrap();
        rig.end_of_tasks();
    });
}

/// A worker that goes to sleep while the queues are closed is woken, and leaves.
#[test]
fn close_races_sleep() {
    check(None, || {
        let rig = Rig::new(1);
        let works = thread::spawn({
            let rig = rig.clone();
            move || assert!(rig.work(&mut Search::new(0), &Arc::default(), false).is_none())
        });
        let closes = thread::spawn({
            let rig = rig.clone();
            move || drop(rig.queues.close())
        });
        works.join().unwrap();
        closes.join().unwrap();
        // It left from the list of those that sleep, or before it was on it.
        rig.end_of_tasks();
    });
}

mod full {
    //! Three parties and more.

    use super::*;

    /// Two tasks from two threads for one worker that sleeps: it runs both. The second one to add a task may find that the worker is
    /// awake by then, and searches.
    #[test]
    fn push_races_push_for_a_sleeping_worker() {
        check(Some(3), || {
            let rig = Rig::new(1);
            let bell = Arc::new(Bell::default());
            let mut search = rig.asleep(0, &bell);
            let works = thread::spawn({
                let rig = rig.clone();
                move || {
                    rig.work(&mut search, &bell, true).unwrap().run();
                    rig.work(&mut search, &bell, false).unwrap().run();
                }
            });
            let [first, second] = [(); 2].map(|()| {
                let rig = rig.clone();
                thread::spawn(move || {
                    assert!(rig.queues.push_shared(rig.task()));
                    rig.queues.notify();
                })
            });
            works.join().unwrap();
            first.join().unwrap();
            second.join().unwrap();
            assert_eq!(rig.ran(), 2);
            rig.end(1);
        });
    }

    /// Two tasks for two workers, of which each runs one and is then busy with it. Whoever takes both tasks to its lane has the other
    /// worker woken, which steals the second.
    #[test]
    fn two_workers_share_two_tasks() {
        check(Some(2), || {
            let rig = Rig::new(2);
            let [first, second] = [0, 1].map(|index| {
                let rig = rig.clone();
                thread::spawn(move || rig.work(&mut Search::new(index), &Arc::default(), false).unwrap().run())
            });
            let pushes = thread::spawn({
                let rig = rig.clone();
                move || {
                    for _ in 0..2 {
                        assert!(rig.queues.push_shared(rig.task()));
                        rig.queues.notify();
                    }
                }
            });
            first.join().unwrap();
            second.join().unwrap();
            pushes.join().unwrap();
            assert_eq!(rig.ran(), 2);
            rig.end(2);
        });
    }
}
