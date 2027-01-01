//! A thread that waits in a `Parker`, against what wakes it. The thread makes its parker itself, and then starts the other one, which the
//! model's own thread joins: loom takes an `unpark` of a thread that waits in a `join` for a fault, and std does not.

use std::sync::Arc;
use std::task::Poll;

use loom::thread;

use super::rig::{OBJECT, Rig, check};
use crate::driver::Parker;
use crate::source::READ;

/// A wake that comes while the thread goes to wait ends the wait: here the thread polls, and the poller is notified.
#[test]
fn wake_races_park_of_who_polls() {
    check(None, || {
        let rig = Rig::new();
        let parks = thread::spawn({
            let rig = rig.clone();
            move || {
                let parker = Parker::new(&rig.reactor);
                let waker = parker.waker().clone();
                let wakes = thread::spawn(move || waker.wake());
                parker.park(None);
                wakes
            }
        });
        parks.join().unwrap().join().unwrap();
        rig.end();
    });
}

/// The same while another thread has the turn to poll: the thread sleeps, and is unparked.
#[test]
fn wake_races_park_of_who_sleeps() {
    check(None, || {
        let rig = Rig::new();
        let turn = rig.reactor.lock();
        let parks = thread::spawn({
            let rig = rig.clone();
            move || {
                let parker = Parker::new(&rig.reactor);
                let waker = parker.waker().clone();
                let wakes = thread::spawn(move || waker.wake());
                parker.park(None);
                wakes
            }
        });
        parks.join().unwrap().join().unwrap();
        drop(turn);
        rig.end();
    });
}

/// Two wakes end one wait.
#[test]
fn wake_races_wake_of_a_parker() {
    check(None, || {
        let rig = Rig::new();
        let parks = thread::spawn({
            let rig = rig.clone();
            move || {
                let parker = Parker::new(&rig.reactor);
                let (first, second) = (parker.waker().clone(), parker.waker().clone());
                let first = thread::spawn(move || first.wake());
                let second = thread::spawn(move || second.wake());
                parker.park(None);
                (first, second)
            }
        });
        let (first, second) = parks.join().unwrap();
        first.join().unwrap();
        second.join().unwrap();
        rig.end();
    });
}

/// A thread that waits for a source in its parker, as `block_on` does, hears of the event: it polls for it itself.
#[test]
fn event_races_park() {
    check(None, || {
        let rig = Rig::new();
        let waits = thread::spawn({
            let rig = rig.clone();
            move || {
                let parker = Parker::new(&rig.reactor);
                let mut ready = rig.ready(READ);
                let mut cx = std::task::Context::from_waker(parker.waker());
                let comes = thread::spawn({
                    let rig = rig.clone();
                    move || rig.os.set(OBJECT, true, false)
                });
                while std::pin::Pin::new(&mut ready).poll(&mut cx).is_pending() {
                    parker.park(None);
                }
                comes
            }
        });
        waits.join().unwrap().join().unwrap();
        rig.end();
    });
}

/// The same while another thread has the turn and handles the event: that one wakes the thread, which sleeps.
#[test]
fn event_of_another_round_races_park() {
    check(Some(3), || {
        let rig = Rig::new();
        let waits = thread::spawn({
            let rig = rig.clone();
            move || {
                let turn = rig.reactor.lock();
                let parker = Parker::new(&rig.reactor);
                let mut ready = rig.ready(READ);
                let mut cx = std::task::Context::from_waker(parker.waker());
                assert!(std::pin::Pin::new(&mut ready).poll(&mut cx).is_pending());
                let polls = thread::spawn({
                    let rig = rig.clone();
                    move || {
                        rig.os.set(OBJECT, true, false);
                        // Waits for the turn, which the first thread gives up below.
                        rig.reactor.lock().react(Some(std::time::Duration::ZERO)).unwrap();
                    }
                });
                drop(turn);
                while std::pin::Pin::new(&mut ready).poll(&mut cx).is_pending() {
                    parker.park(None);
                }
                polls
            }
        });
        waits.join().unwrap().join().unwrap();
        rig.end();
    });
}

/// A reactor that stops while a thread polls it in a parker: the thread gives up the turn without being woken, for the reactor's own thread,
/// which may wait for it. It still hears its waker afterwards.
#[test]
fn stop_races_park() {
    check(None, || {
        let rig = Rig::new();
        let parks = thread::spawn({
            let rig = rig.clone();
            move || {
                let parker = Parker::new(&rig.reactor);
                let waker = parker.waker().clone();
                let stops = thread::spawn({
                    let rig = rig.clone();
                    move || {
                        rig.reactor.stop();
                        drop(rig.reactor.lock());
                        waker.wake();
                    }
                });
                parker.park(None);
                stops
            }
        });
        parks.join().unwrap().join().unwrap();
        rig.end();
    });
}

/// Two threads in their parkers, one of which gets the turn: a wake of each ends its wait, whichever polls.
#[test]
fn two_parkers_and_their_wakes() {
    check(Some(2), || {
        let rig = Rig::new();
        let park = |rig: Arc<Rig>| {
            move || {
                let parker = Parker::new(&rig.reactor);
                let waker = parker.waker().clone();
                let wakes = thread::spawn(move || waker.wake());
                parker.park(None);
                wakes
            }
        };
        let first = thread::spawn(park(rig.clone()));
        let second = thread::spawn(park(rig.clone()));
        first.join().unwrap().join().unwrap();
        second.join().unwrap().join().unwrap();
        rig.end();
    });
}

/// Nothing is ready: a `Poll::Pending` that no event follows does not end by itself, so the models above mean something.
#[test]
fn a_wait_without_an_event_is_pending() {
    let rig_made = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
    let made = rig_made.clone();
    loom::model(move || {
        let rig = Rig::new();
        let mut ready = rig.ready(READ);
        assert!(matches!(rig.poll(&mut ready), Poll::Pending));
        rig.react();
        assert!(matches!(rig.poll(&mut ready), Poll::Pending));
        assert_eq!(rig.awaiter.wakes(), 0);
        drop(ready);
        rig.end();
        made.store(true, std::sync::atomic::Ordering::SeqCst);
    });
    assert!(rig_made.load(std::sync::atomic::Ordering::SeqCst));
}
