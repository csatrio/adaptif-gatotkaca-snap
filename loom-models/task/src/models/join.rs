//! The join handle against the end of the task.

use std::task::Poll;

use loom::thread;

use super::rig::{Pending, Rig, check};

/// Whoever awaits a task that ends meanwhile gets the output, or is woken for it.
#[test]
fn join_races_run() {
    check(None, || {
        let (rig, task, mut handle) = Rig::new(true);
        let rig = std::sync::Arc::new(rig);
        let runs = thread::spawn(move || task.run());
        let joins = thread::spawn({
            let rig = rig.clone();
            move || {
                let polled = rig.poll(&mut handle).map(|output| output.is_ok());
                (handle, polled)
            }
        });
        runs.join().unwrap();
        let (mut handle, polled) = joins.join().unwrap();
        match polled {
            Poll::Ready(ok) => assert!(ok),
            Poll::Pending => {
                assert!(rig.awaiter.wakes() >= 1, "the awaiter is woken");
                assert!(matches!(rig.poll(&mut handle), Poll::Ready(Ok(_))));
            }
        }
        drop(handle);
        std::sync::Arc::into_inner(rig).unwrap().end();
    });
}

/// The same for a handle that waited already, with another waker: the new one is woken.
#[test]
fn join_again_races_run() {
    check(None, || {
        let (rig, task, mut handle) = Rig::new(true);
        let first = std::sync::Arc::new(super::rig::Awaiter::default());
        let waker = std::task::Waker::from(first.clone());
        assert!(std::pin::Pin::new(&mut handle).poll(&mut std::task::Context::from_waker(&waker)).is_pending());
        drop(waker);
        let rig = std::sync::Arc::new(rig);
        let runs = thread::spawn(move || task.run());
        let joins = thread::spawn({
            let rig = rig.clone();
            move || {
                let polled = rig.poll(&mut handle).map(|output| output.is_ok());
                (handle, polled)
            }
        });
        runs.join().unwrap();
        let (mut handle, polled) = joins.join().unwrap();
        match polled {
            Poll::Ready(ok) => assert!(ok),
            Poll::Pending => {
                assert!(rig.awaiter.wakes() >= 1, "the awaiter of the last poll is woken");
                assert!(matches!(rig.poll(&mut handle), Poll::Ready(Ok(_))));
            }
        }
        drop(handle);
        assert_eq!(std::sync::Arc::strong_count(&first), 1, "the waker that was replaced is dropped");
        std::sync::Arc::into_inner(rig).unwrap().end();
    });
}

/// A handle that goes while the task ends: the output is dropped once, by either.
#[test]
fn detach_races_run() {
    check(None, || {
        let (rig, task, handle) = Rig::new(true);
        let runs = thread::spawn(move || task.run());
        let detaches = thread::spawn(move || drop(handle));
        runs.join().unwrap();
        detaches.join().unwrap();
        assert_eq!(rig.scheduled(), 0);
        rig.end();
    });
}

/// The same for a handle that waited: its waker is taken out by one of the two, and dropped.
#[test]
fn detach_of_a_waiting_handle_races_run() {
    check(None, || {
        let (rig, task, mut handle) = Rig::new(true);
        assert!(rig.poll(&mut handle).is_pending());
        let runs = thread::spawn(move || task.run());
        let detaches = thread::spawn(move || drop(handle));
        runs.join().unwrap();
        detaches.join().unwrap();
        rig.end();
    });
}

/// Whoever awaits a task whose runnable is dropped meanwhile learns that it was cancelled.
#[test]
fn join_races_drop_of_the_runnable() {
    check(None, || {
        let (rig, task, mut handle) = Rig::new(false);
        let rig = std::sync::Arc::new(rig);
        let drops = thread::spawn(move || drop(task));
        let joins = thread::spawn({
            let rig = rig.clone();
            move || {
                let polled = rig.poll(&mut handle).map(|output| output.is_ok());
                assert!(polled.is_pending() || rig.future_is_gone(), "cancelled is said of a future that is gone");
                (handle, polled)
            }
        });
        drops.join().unwrap();
        let (mut handle, polled) = joins.join().unwrap();
        match polled {
            Poll::Ready(ok) => assert!(!ok),
            Poll::Pending => {
                assert!(rig.awaiter.wakes() >= 1, "the awaiter is woken");
                assert!(matches!(rig.poll(&mut handle), Poll::Ready(Err(_))));
            }
        }
        drop(handle);
        std::sync::Arc::into_inner(rig).unwrap().end();
    });
}

/// The last waker and the handle go at the same time: one of them schedules the task, once, to have its future dropped.
#[test]
fn detach_races_drop_of_the_last_waker() {
    check(None, || {
        let (rig, handle, waker) = Rig::waiting();
        let drops = thread::spawn(move || drop(waker));
        let detaches = thread::spawn(move || drop(handle));
        drops.join().unwrap();
        detaches.join().unwrap();
        assert_eq!(rig.scheduled(), 1, "scheduled once, to be dropped");
        rig.end();
    });
}

/// A wake while somebody begins to await the task: one runnable, and the awaiter hears of the end.
#[test]
fn join_races_wake() {
    check(None, || {
        let (rig, mut handle, waker) = Rig::waiting();
        let rig = std::sync::Arc::new(rig);
        let wakes = thread::spawn(move || waker.wake());
        let joins = thread::spawn({
            let rig = rig.clone();
            move || {
                assert!(rig.poll(&mut handle).is_pending());
                handle
            }
        });
        wakes.join().unwrap();
        let mut handle = joins.join().unwrap();
        assert_eq!(rig.scheduled(), 1, "one runnable");
        rig.open();
        rig.settle();
        assert!(rig.awaiter.wakes() >= 1, "the awaiter is woken");
        assert!(matches!(rig.poll(&mut handle), Poll::Ready(Ok(_))));
        drop(handle);
        std::sync::Arc::into_inner(rig).unwrap().end();
    });
}

/// The handle goes during a poll that stays pending and keeps no waker: after both nobody can wake the task, and one of the two schedules it,
/// once, to have its future dropped.
#[test]
fn detach_races_pending_run_of_a_task_without_wakers() {
    check(None, || {
        let (rig, task, handle) = Rig::with(false, Pending::Forgets);
        let runs = thread::spawn(move || task.run());
        let detaches = thread::spawn(move || drop(handle));
        assert!(!runs.join().unwrap());
        detaches.join().unwrap();
        assert_eq!(rig.scheduled(), 1, "scheduled once, to be dropped");
        rig.end();
    });
}

/// The same for the last abort handle of a task whose join handle is gone.
#[test]
fn drop_of_the_last_abort_handle_races_pending_run() {
    check(None, || {
        let (rig, task, handle) = Rig::with(false, Pending::Forgets);
        let other = handle.abort_handle();
        drop(handle);
        let runs = thread::spawn(move || task.run());
        let drops = thread::spawn(move || drop(other));
        assert!(!runs.join().unwrap());
        drops.join().unwrap();
        assert_eq!(rig.scheduled(), 1, "scheduled once, to be dropped");
        rig.end();
    });
}

/// An abort handle that is made during the last poll: the count holds, and the task is freed when it goes.
#[test]
fn abort_handle_races_last_run() {
    check(None, || {
        let (rig, task, handle) = Rig::new(true);
        let runs = thread::spawn(move || task.run());
        let makes = thread::spawn(move || {
            let other = handle.abort_handle();
            drop(handle);
            other
        });
        runs.join().unwrap();
        let other = makes.join().unwrap();
        assert!(other.is_finished());
        assert_eq!(rig.scheduled(), 0);
        drop(other);
        rig.end();
    });
}

/// `is_finished` says so only of a task whose future is gone: here it ends with its last poll.
#[test]
fn is_finished_races_last_run() {
    check(None, || {
        let (rig, task, handle) = Rig::new(true);
        let rig = std::sync::Arc::new(rig);
        let runs = thread::spawn(move || task.run());
        let looks = thread::spawn({
            let rig = rig.clone();
            move || {
                assert!(!handle.is_finished() || rig.future_is_gone(), "finished is said of a future that is gone");
                handle
            }
        });
        runs.join().unwrap();
        let handle = looks.join().unwrap();
        assert!(handle.is_finished());
        drop(handle);
        std::sync::Arc::into_inner(rig).unwrap().end();
    });
}

/// The same for a task whose runnable is dropped.
#[test]
fn is_finished_races_drop_of_the_runnable() {
    check(None, || {
        let (rig, task, handle) = Rig::new(false);
        let rig = std::sync::Arc::new(rig);
        let drops = thread::spawn(move || drop(task));
        let looks = thread::spawn({
            let rig = rig.clone();
            move || {
                assert!(!handle.is_finished() || rig.future_is_gone(), "finished is said of a future that is gone");
                handle
            }
        });
        drops.join().unwrap();
        let handle = looks.join().unwrap();
        assert!(handle.is_finished());
        drop(handle);
        std::sync::Arc::into_inner(rig).unwrap().end();
    });
}

/// Whoever awaits a task that is refused meanwhile learns why: the reason is there before the task counts as ended.
#[test]
fn join_races_refuse() {
    check(None, || {
        let (rig, task, mut handle) = Rig::new(false);
        let rig = std::sync::Arc::new(rig);
        let refuses = thread::spawn(move || task.refuse(std::sync::Arc::new(std::io::ErrorKind::OutOfMemory.into())));
        let joins = thread::spawn({
            let rig = rig.clone();
            move || {
                let polled = rig.poll(&mut handle).map(|output| output.err().map(|error| error.refusal().is_some()));
                (handle, polled)
            }
        });
        refuses.join().unwrap();
        let (mut handle, polled) = joins.join().unwrap();
        match polled {
            Poll::Ready(refused) => assert_eq!(refused, Some(true), "refused, with the reason"),
            Poll::Pending => {
                assert!(rig.awaiter.wakes() >= 1, "the awaiter is woken");
                let Poll::Ready(Err(error)) = rig.poll(&mut handle) else { panic!("the task was refused") };
                assert!(error.refusal().is_some(), "with the reason");
            }
        }
        drop(handle);
        std::sync::Arc::into_inner(rig).unwrap().end();
    });
}
