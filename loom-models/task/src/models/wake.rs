//! Waking against waking, and against the poll.

use loom::thread;

use super::rig::{Pending, Rig, check};

/// Two wakes of a task that waits make one runnable.
#[test]
fn wake_races_wake() {
    check(None, || {
        let (rig, mut handle, waker) = Rig::waiting();
        let other = waker.clone();
        let first = thread::spawn(move || waker.wake());
        let second = thread::spawn(move || other.wake());
        first.join().unwrap();
        second.join().unwrap();
        assert_eq!(rig.scheduled(), 1, "one runnable");
        rig.open();
        rig.settle();
        assert!(matches!(rig.poll(&mut handle), std::task::Poll::Ready(Ok(_))));
        drop(handle);
        rig.end();
    });
}

/// A wake that comes while the task is polled is not lost: the poll sees what the waker did, or the task is scheduled again.
#[test]
fn wake_races_run() {
    check(None, || {
        let (rig, mut handle, waker) = Rig::waiting();
        waker.wake_by_ref();
        let task = rig.pop().unwrap();
        let open = rig.open.clone();
        let runs = thread::spawn(move || task.run());
        let wakes = thread::spawn(move || {
            open.store(true, loom::sync::atomic::Ordering::Release);
            waker.wake();
        });
        let again = runs.join().unwrap();
        wakes.join().unwrap();
        // A wake after the poll schedules it as well, by itself.
        assert!(rig.scheduled() <= 1, "one runnable at most");
        assert!(!again || rig.scheduled() == 1, "`run` scheduled the task again if it says so");
        rig.settle();
        assert!(matches!(rig.poll(&mut handle), std::task::Poll::Ready(Ok(_))), "the task saw the wake");
        drop(handle);
        rig.end();
    });
}

/// A waker that is cloned while another is dropped: the count of both holds.
#[test]
fn clone_races_drop_of_a_waker() {
    check(None, || {
        let (rig, handle, waker) = Rig::waiting();
        let other = waker.clone();
        let clones = thread::spawn(move || waker.clone());
        let drops = thread::spawn(move || drop(other));
        let clone = clones.join().unwrap();
        drops.join().unwrap();
        assert_eq!(rig.scheduled(), 0, "the task still has wakers");
        drop(handle);
        drop(clone);
        assert_eq!(rig.scheduled(), 1, "nobody can wake it any more: scheduled once, to be dropped");
        rig.end();
    });
}

/// A wake while the join handle goes: one runnable, and the task runs on without its handle.
#[test]
fn wake_races_detach() {
    check(None, || {
        let (rig, handle, waker) = Rig::waiting();
        let wakes = thread::spawn(move || waker.wake());
        let detaches = thread::spawn(move || drop(handle));
        wakes.join().unwrap();
        detaches.join().unwrap();
        assert_eq!(rig.scheduled(), 1, "one runnable");
        rig.open();
        rig.end();
    });
}

/// The last waker goes while the task ends: the task is freed once, by either.
#[test]
fn drop_of_the_last_waker_races_last_run() {
    check(None, || {
        let (rig, mut handle, waker) = Rig::waiting();
        waker.wake_by_ref();
        let task = rig.pop().unwrap();
        rig.open();
        let runs = thread::spawn(move || task.run());
        let drops = thread::spawn(move || drop(waker));
        runs.join().unwrap();
        drops.join().unwrap();
        assert_eq!(rig.scheduled(), 0);
        assert!(matches!(rig.poll(&mut handle), std::task::Poll::Ready(Ok(_))));
        drop(handle);
        rig.end();
    });
}

/// A wake while the runnable is dropped: the task is cancelled, and never scheduled again.
#[test]
fn wake_races_drop_of_the_runnable() {
    check(None, || {
        let (rig, mut handle, waker) = Rig::waiting();
        waker.wake_by_ref();
        let task = rig.pop().unwrap();
        let drops = thread::spawn(move || drop(task));
        let wakes = thread::spawn(move || waker.wake());
        drops.join().unwrap();
        wakes.join().unwrap();
        assert_eq!(rig.scheduled(), 0, "a cancelled task is not scheduled");
        assert!(matches!(rig.poll(&mut handle), std::task::Poll::Ready(Err(_))));
        drop(handle);
        rig.end();
    });
}

/// A wake during the last poll: the task ends, and no runnable is left of it.
#[test]
fn wake_races_last_run() {
    check(None, || {
        let (rig, mut handle, waker) = Rig::waiting();
        waker.wake_by_ref();
        let task = rig.pop().unwrap();
        rig.open();
        let runs = thread::spawn(move || task.run());
        let wakes = thread::spawn(move || waker.wake());
        assert!(!runs.join().unwrap(), "a task that ended is not scheduled again");
        wakes.join().unwrap();
        assert_eq!(rig.scheduled(), 0, "a task that ended is not scheduled");
        assert!(handle.is_finished(), "and does not look as if it were");
        assert!(matches!(rig.poll(&mut handle), std::task::Poll::Ready(Ok(_))));
        drop(handle);
        rig.end();
    });
}

/// A task that wakes itself in its poll, and is woken from outside meanwhile: one runnable after the poll, whoever was first.
#[test]
fn wake_races_run_of_a_task_that_wakes_itself() {
    check(None, || {
        let (rig, task, mut handle) = Rig::with(false, Pending::WakesItself);
        assert!(task.run(), "it woke itself");
        let waker = rig.left_waker();
        let task = rig.pop().unwrap();
        let runs = thread::spawn(move || task.run());
        let wakes = thread::spawn(move || waker.wake());
        assert!(runs.join().unwrap(), "it woke itself");
        wakes.join().unwrap();
        assert_eq!(rig.scheduled(), 1, "one runnable");
        rig.open();
        rig.settle();
        assert!(matches!(rig.poll(&mut handle), std::task::Poll::Ready(Ok(_))));
        drop(handle);
        rig.end();
    });
}
