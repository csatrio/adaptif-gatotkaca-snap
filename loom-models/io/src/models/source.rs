//! Waiting for a source, against its events, its removal and the end of the reactor.

use std::task::Poll;

use loom::thread;

use super::rig::{OBJECT, Rig, check};
use crate::source::{READ, WRITE};

/// An event that comes while a future begins to wait for it is not lost: the future is woken, and then ready.
#[test]
fn wait_races_event() {
    check(None, || {
        let rig = Rig::new();
        let waits = thread::spawn({
            let rig = rig.clone();
            move || {
                let mut ready = rig.ready(READ);
                assert!(rig.poll(&mut ready).is_pending(), "no event since it began");
                ready
            }
        });
        let comes = thread::spawn({
            let rig = rig.clone();
            move || {
                rig.os.set(OBJECT, true, false);
                rig.react();
            }
        });
        let mut ready = waits.join().unwrap();
        comes.join().unwrap();
        // Whoever polls next takes what the round above did not see.
        rig.react();
        assert!(rig.awaiter.wakes() >= 1, "the waiter is woken");
        assert!(rig.until_ready(|| rig.poll(&mut ready)).is_ok());
        drop(ready);
        rig.end();
    });
}

/// The same for `poll_ready`, which keeps one waker.
#[test]
fn poll_ready_races_event() {
    check(None, || {
        let rig = Rig::new();
        let poll = |rig: &Rig| {
            let waker = std::task::Waker::from(rig.awaiter.clone());
            rig.source.poll_ready(&rig.reactor, WRITE, &mut std::task::Context::from_waker(&waker))
        };
        let waits = thread::spawn({
            let rig = rig.clone();
            move || assert!(poll(&rig).is_pending(), "no event since it began")
        });
        let comes = thread::spawn({
            let rig = rig.clone();
            move || {
                rig.os.set(OBJECT, false, true);
                rig.react();
            }
        });
        waits.join().unwrap();
        comes.join().unwrap();
        rig.react();
        assert!(rig.awaiter.wakes() >= 1, "the waiter is woken");
        assert!(rig.until_ready(|| poll(&rig)).is_ok());
        rig.end();
    });
}

/// Two futures that begin to wait for the two directions of one source: the poller is asked for both, whichever came last.
#[test]
fn wait_to_read_races_wait_to_write() {
    check(None, || {
        let rig = Rig::new();
        let wait = |direction| {
            let rig = rig.clone();
            thread::spawn(move || {
                let mut ready = rig.ready(direction);
                assert!(rig.poll(&mut ready).is_pending());
                ready
            })
        };
        let (reads, writes) = (wait(READ), wait(WRITE));
        let (mut reads, mut writes) = (reads.join().unwrap(), writes.join().unwrap());
        rig.os.set(OBJECT, true, true);
        rig.react();
        assert_eq!(rig.awaiter.wakes(), 2, "both are woken");
        assert!(matches!(rig.poll(&mut reads), Poll::Ready(Ok(()))));
        assert!(matches!(rig.poll(&mut writes), Poll::Ready(Ok(()))));
        drop((reads, writes));
        rig.end();
    });
}

/// A future that begins to wait while its source is taken out gets the error, or is woken to get it.
#[test]
fn wait_races_removal() {
    check(None, || {
        let rig = Rig::new();
        let waits = thread::spawn({
            let rig = rig.clone();
            move || {
                let mut ready = rig.ready(READ);
                let polled = rig.poll(&mut ready).map(|result| result.is_ok());
                (ready, polled)
            }
        });
        let removes = thread::spawn({
            let rig = rig.clone();
            move || rig.reactor.remove_io(&rig.source)
        });
        let (mut ready, polled) = waits.join().unwrap();
        removes.join().unwrap();
        match polled {
            Poll::Ready(ok) => assert!(!ok),
            Poll::Pending => assert!(rig.awaiter.wakes() >= 1, "the waiter is woken"),
        }
        assert!(matches!(rig.poll(&mut ready), Poll::Ready(Err(_))));
        drop(ready);
        rig.end();
    });
}

/// A future that begins to wait while the reactor stops gets the error, or is woken to get it.
#[test]
fn wait_races_stop() {
    check(None, || {
        let rig = Rig::new();
        let waits = thread::spawn({
            let rig = rig.clone();
            move || {
                let mut ready = rig.ready(READ);
                let polled = rig.poll(&mut ready).map(|result| result.is_ok());
                (ready, polled)
            }
        });
        let stops = thread::spawn({
            let rig = rig.clone();
            move || {
                // What the thread of `Reactor::run` does when it ends.
                rig.reactor.stop();
                rig.reactor.release_waiters();
            }
        });
        let (mut ready, polled) = waits.join().unwrap();
        stops.join().unwrap();
        match polled {
            Poll::Ready(ok) => assert!(!ok),
            Poll::Pending => assert!(rig.awaiter.wakes() >= 1, "the waiter is woken"),
        }
        assert!(matches!(rig.poll(&mut ready), Poll::Ready(Err(_))));
        drop(ready);
        rig.end();
    });
}

/// A source that is taken out during the round that has its event: no lock waits for the other, and who waited is woken.
#[test]
fn removal_races_dispatch() {
    check(None, || {
        let rig = Rig::new();
        let mut ready = rig.ready(READ);
        assert!(rig.poll(&mut ready).is_pending());
        let removes = thread::spawn({
            let rig = rig.clone();
            move || rig.reactor.remove_io(&rig.source)
        });
        let comes = thread::spawn({
            let rig = rig.clone();
            move || {
                rig.os.set(OBJECT, true, false);
                rig.react();
            }
        });
        removes.join().unwrap();
        comes.join().unwrap();
        assert!(rig.awaiter.wakes() >= 1, "the waiter is woken");
        assert!(matches!(rig.poll(&mut ready), Poll::Ready(Err(_))));
        drop(ready);
        rig.end();
    });
}

/// A future that is dropped during the round that has its event: its waker goes with one of the two.
#[test]
fn drop_of_a_waiter_races_dispatch() {
    check(None, || {
        let rig = Rig::new();
        let mut ready = rig.ready(READ);
        assert!(rig.poll(&mut ready).is_pending());
        let drops = thread::spawn(move || drop(ready));
        let comes = thread::spawn({
            let rig = rig.clone();
            move || {
                rig.os.set(OBJECT, true, false);
                rig.react();
            }
        });
        drops.join().unwrap();
        comes.join().unwrap();
        rig.end();
    });
}

/// Of two that wait for one direction, one leaves while the event comes: the other one is still woken.
#[test]
fn drop_of_one_waiter_races_event_for_another() {
    check(None, || {
        let rig = Rig::new();
        let (mut stays, mut leaves) = (rig.ready(READ), rig.ready(READ));
        assert!(rig.poll(&mut leaves).is_pending());
        assert!(rig.poll(&mut stays).is_pending());
        let drops = thread::spawn(move || drop(leaves));
        let comes = thread::spawn({
            let rig = rig.clone();
            move || {
                rig.os.set(OBJECT, true, false);
                rig.react();
            }
        });
        drops.join().unwrap();
        comes.join().unwrap();
        assert!(rig.awaiter.wakes() >= 1, "who stays is woken");
        assert!(rig.until_ready(|| rig.poll(&mut stays)).is_ok());
        drop(stays);
        rig.end();
    });
}

/// A wait that the poller refuses, while another one waits already and an event comes: the refused one leaves no waker behind, and the
/// other is woken, by the event or to ask again.
#[test]
fn refused_wait_races_event() {
    check(None, || {
        let rig = Rig::new();
        let mut first = rig.ready(READ);
        assert!(rig.poll(&mut first).is_pending());
        rig.os.refuse(true);
        let waits = thread::spawn({
            let rig = rig.clone();
            move || {
                let mut ready = rig.ready(WRITE);
                assert!(matches!(rig.poll(&mut ready), Poll::Ready(Err(_))), "the poller refused");
            }
        });
        let comes = thread::spawn({
            let rig = rig.clone();
            move || {
                rig.os.set(OBJECT, true, false);
                rig.react();
            }
        });
        waits.join().unwrap();
        comes.join().unwrap();
        rig.os.refuse(false);
        rig.react();
        assert!(rig.awaiter.wakes() >= 1, "who waited is woken");
        drop(first);
        rig.end();
    });
}
