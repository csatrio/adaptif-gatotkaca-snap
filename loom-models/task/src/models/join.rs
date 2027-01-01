//! The join handle against the end of the task.

use std::task::Poll;

use loom::thread;

use super::rig::{Rig, check};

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
