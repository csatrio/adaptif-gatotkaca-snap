//! Cancelling against everything else.

use std::task::Poll;

use loom::thread;

use super::rig::{Pending, Rig, check};

/// A task that is cancelled during its last poll keeps its output, or has none: never both, and never the future twice.
#[test]
fn abort_races_last_run() {
    check(None, || {
        let (rig, task, handle) = Rig::new(true);
        let runs = thread::spawn(move || task.run());
        let aborts = thread::spawn(move || {
            handle.abort();
            handle
        });
        runs.join().unwrap();
        let mut handle = aborts.join().unwrap();
        rig.settle();
        assert!(rig.poll(&mut handle).is_ready(), "ended either way");
        drop(handle);
        rig.end();
    });
}

/// A task that is cancelled while a poll of it is pending ends with that poll, and whoever awaits it is woken.
#[test]
fn abort_races_pending_run() {
    check(None, || {
        let (rig, task, mut handle) = Rig::new(false);
        assert!(rig.poll(&mut handle).is_pending());
        let runs = thread::spawn(move || task.run());
        let aborts = thread::spawn(move || {
            handle.abort();
            handle
        });
        runs.join().unwrap();
        let mut handle = aborts.join().unwrap();
        rig.settle();
        assert!(rig.awaiter.wakes() >= 1, "the awaiter is woken");
        assert!(rig.future_is_gone(), "the future went with the poll, not with the handle");
        assert!(matches!(rig.poll(&mut handle), Poll::Ready(Err(_))));
        drop(handle);
        rig.end();
    });
}

/// A wake and a cancellation of a task that waits make one runnable, and the task is cancelled.
#[test]
fn abort_races_wake() {
    check(None, || {
        let (rig, handle, waker) = Rig::waiting();
        let wakes = thread::spawn(move || waker.wake());
        let aborts = thread::spawn(move || {
            handle.abort();
            handle
        });
        wakes.join().unwrap();
        let mut handle = aborts.join().unwrap();
        assert_eq!(rig.scheduled(), 1, "one runnable");
        rig.settle();
        assert!(matches!(rig.poll(&mut handle), Poll::Ready(Err(_))));
        drop(handle);
        rig.end();
    });
}

/// Two cancellations, one of an abort handle, make one runnable.
#[test]
fn abort_races_abort() {
    check(None, || {
        let (rig, handle, waker) = Rig::waiting();
        let other = handle.abort_handle();
        let first = thread::spawn(move || {
            handle.abort();
            handle
        });
        let second = thread::spawn(move || other.abort());
        let mut handle = first.join().unwrap();
        second.join().unwrap();
        assert_eq!(rig.scheduled(), 1, "one runnable");
        drop(waker);
        rig.settle();
        assert!(matches!(rig.poll(&mut handle), Poll::Ready(Err(_))));
        drop(handle);
        rig.end();
    });
}

/// An abort handle that cancels while the join handle goes: the task is scheduled once, and freed when the abort handle is gone too.
#[test]
fn abort_races_detach() {
    check(None, || {
        let (rig, handle, waker) = Rig::waiting();
        drop(waker);
        let other = handle.abort_handle();
        let aborts = thread::spawn(move || {
            other.abort();
            other
        });
        let detaches = thread::spawn(move || drop(handle));
        let other = aborts.join().unwrap();
        detaches.join().unwrap();
        assert_eq!(rig.scheduled(), 1, "one runnable");
        rig.settle();
        assert!(other.is_finished());
        drop(other);
        rig.end();
    });
}

/// Whoever awaits a task that an abort handle cancels meanwhile is woken once its future is gone, and learns that it was cancelled.
#[test]
fn abort_races_join() {
    check(None, || {
        let (rig, mut handle, waker) = Rig::waiting();
        drop(waker);
        let other = handle.abort_handle();
        let rig = std::sync::Arc::new(rig);
        let aborts = thread::spawn(move || other.abort());
        let joins = thread::spawn({
            let rig = rig.clone();
            move || {
                assert!(rig.poll(&mut handle).is_pending(), "its future is still there");
                handle
            }
        });
        aborts.join().unwrap();
        let mut handle = joins.join().unwrap();
        assert_eq!(rig.scheduled(), 1, "one runnable");
        rig.settle();
        assert!(rig.awaiter.wakes() >= 1, "the awaiter is woken");
        assert!(matches!(rig.poll(&mut handle), Poll::Ready(Err(_))));
        drop(handle);
        std::sync::Arc::into_inner(rig).unwrap().end();
    });
}

/// A task that wakes itself in its poll, and is cancelled meanwhile: it is not scheduled for another poll that would never end it, but
/// dropped, by that poll or by one more runnable.
#[test]
fn abort_races_run_of_a_task_that_wakes_itself() {
    check(None, || {
        let (rig, task, handle) = Rig::with(false, Pending::WakesItself);
        let runs = thread::spawn(move || task.run());
        let aborts = thread::spawn(move || {
            handle.abort();
            handle
        });
        runs.join().unwrap();
        let mut handle = aborts.join().unwrap();
        assert!(rig.scheduled() <= 1, "one runnable at most");
        // Not `settle`: a task that still wakes itself would be polled for ever.
        drop(rig.take_left_waker());
        if let Some(task) = rig.pop() {
            assert!(!task.run(), "a cancelled task is not polled");
        }
        assert!(rig.future_is_gone());
        assert!(matches!(rig.poll(&mut handle), Poll::Ready(Err(_))));
        drop(handle);
        rig.end();
    });
}

/// A task that is cancelled while its runnable is refused: whoever awaits it learns the reason, whichever came first.
#[test]
fn abort_races_refuse() {
    check(None, || {
        let (rig, task, handle) = Rig::new(false);
        let refuses = thread::spawn(move || task.refuse(std::sync::Arc::new(std::io::ErrorKind::OutOfMemory.into())));
        let aborts = thread::spawn(move || {
            handle.abort();
            handle
        });
        refuses.join().unwrap();
        let mut handle = aborts.join().unwrap();
        assert_eq!(rig.scheduled(), 0, "its one runnable is gone");
        let Poll::Ready(Err(error)) = rig.poll(&mut handle) else { panic!("the task was refused") };
        assert!(error.refusal().is_some(), "with the reason");
        drop(handle);
        rig.end();
    });
}

mod full {
    //! Three parties. The small models race two; these show that a third one between them changes nothing.

    use super::*;

    /// A cancellation and the going of the handle, in that order on one thread, during the last poll: the output is dropped once, by the
    /// poll or by the handle, and the task is freed once.
    #[test]
    fn abort_then_detach_race_last_run() {
        check(None, || {
            let (rig, task, handle) = Rig::new(true);
            let runs = thread::spawn(move || task.run());
            let leaves = thread::spawn(move || {
                handle.abort();
                drop(handle);
            });
            runs.join().unwrap();
            leaves.join().unwrap();
            rig.end();
        });
    }

    /// A poll that stays pending, a wake and a cancellation, on three threads: the task ends cancelled, with one runnable at most.
    #[test]
    fn abort_races_wake_races_pending_run() {
        check(Some(3), || {
            let (rig, handle, waker) = Rig::waiting();
            waker.wake_by_ref();
            let task = rig.pop().unwrap();
            let runs = thread::spawn(move || task.run());
            let wakes = thread::spawn(move || waker.wake());
            let aborts = thread::spawn(move || {
                handle.abort();
                handle
            });
            runs.join().unwrap();
            wakes.join().unwrap();
            let mut handle = aborts.join().unwrap();
            assert!(rig.scheduled() <= 1, "one runnable at most");
            rig.settle();
            assert!(matches!(rig.poll(&mut handle), Poll::Ready(Err(_))));
            drop(handle);
            rig.end();
        });
    }

    /// The end of the task, whoever awaits it, and a cancellation by an abort handle, on three threads.
    #[test]
    fn abort_races_join_races_last_run() {
        check(Some(3), || {
            let (rig, task, mut handle) = Rig::new(true);
            let other = handle.abort_handle();
            let rig = std::sync::Arc::new(rig);
            let runs = thread::spawn(move || task.run());
            let aborts = thread::spawn(move || other.abort());
            let joins = thread::spawn({
                let rig = rig.clone();
                move || {
                    let pending = rig.poll(&mut handle).is_pending();
                    (handle, pending)
                }
            });
            runs.join().unwrap();
            aborts.join().unwrap();
            let (mut handle, pending) = joins.join().unwrap();
            rig.settle();
            if pending {
                assert!(rig.awaiter.wakes() >= 1, "the awaiter is woken");
                assert!(rig.poll(&mut handle).is_ready());
            }
            drop(handle);
            std::sync::Arc::into_inner(rig).unwrap().end();
        });
    }

    /// The join handle and the last abort handle go during a poll that stays pending and keeps no waker, on three threads: one of the three
    /// schedules the task, once.
    #[test]
    fn detach_races_drop_of_the_last_abort_handle_races_pending_run() {
        check(Some(3), || {
            let (rig, task, handle) = Rig::with(false, Pending::Forgets);
            let other = handle.abort_handle();
            let runs = thread::spawn(move || task.run());
            let detaches = thread::spawn(move || drop(handle));
            let drops = thread::spawn(move || drop(other));
            runs.join().unwrap();
            detaches.join().unwrap();
            drops.join().unwrap();
            assert_eq!(rig.scheduled(), 1, "scheduled once, to be dropped");
            rig.end();
        });
    }

    /// Two wakes and a poll, on three threads, the second wake with what the poll waits for: one runnable at most, and the task ends without
    /// another wake.
    #[test]
    fn wake_races_wake_races_run() {
        check(Some(3), || {
            let (rig, mut handle, waker) = Rig::waiting();
            waker.wake_by_ref();
            let task = rig.pop().unwrap();
            let other = waker.clone();
            let open = rig.open.clone();
            let runs = thread::spawn(move || task.run());
            let first = thread::spawn(move || waker.wake());
            let second = thread::spawn(move || {
                open.store(true, loom::sync::atomic::Ordering::Release);
                other.wake();
            });
            runs.join().unwrap();
            first.join().unwrap();
            second.join().unwrap();
            assert!(rig.scheduled() <= 1, "one runnable at most");
            rig.settle();
            assert!(matches!(rig.poll(&mut handle), Poll::Ready(Ok(_))), "the task saw the wake");
            drop(handle);
            rig.end();
        });
    }
}
