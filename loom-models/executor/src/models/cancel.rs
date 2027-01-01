//! The cancellation token (`src/cancellation.rs`): cancelling against whoever waits, and against a new child.

use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll, Waker};

use loom::thread;

use super::rig::{Awaiter, check};
use crate::cancellation::{CancellationToken, Cancelled};

fn poll(wait: &mut Cancelled, awaiter: &Arc<Awaiter>) -> Poll<()> {
    Pin::new(wait).poll(&mut Context::from_waker(&Waker::from(awaiter.clone())))
}

/// Whoever begins to wait for a token that is cancelled meanwhile is ready, or woken.
#[test]
fn cancel_races_wait() {
    check(None, || {
        let token = CancellationToken::new();
        let awaiter = Arc::new(Awaiter::default());
        let waits = thread::spawn({
            let (token, awaiter) = (token.clone(), awaiter.clone());
            move || {
                let mut wait = token.cancelled();
                let polled = poll(&mut wait, &awaiter);
                (wait, polled)
            }
        });
        let cancels = thread::spawn(move || token.cancel());
        let (mut wait, polled) = waits.join().unwrap();
        cancels.join().unwrap();
        if polled.is_pending() {
            assert_eq!(awaiter.wakes(), 1, "the one who waits is woken");
            assert!(poll(&mut wait, &awaiter).is_ready());
        }
        drop(wait);
        assert_eq!(Arc::strong_count(&awaiter), 1, "no waker is left");
    });
}

/// A child that is made while its parent is cancelled is cancelled too.
#[test]
fn cancel_races_child_token() {
    check(None, || {
        let token = CancellationToken::new();
        let makes = thread::spawn({
            let token = token.clone();
            move || token.child_token()
        });
        let cancels = thread::spawn(move || token.cancel());
        let child = makes.join().unwrap();
        cancels.join().unwrap();
        assert!(child.is_cancelled());
    });
}

/// Whoever stops waiting while the token is cancelled leaves no waker behind.
#[test]
fn cancel_races_drop_of_a_waiter() {
    check(None, || {
        let token = CancellationToken::new();
        let awaiter = Arc::new(Awaiter::default());
        let mut wait = token.cancelled();
        assert!(poll(&mut wait, &awaiter).is_pending());
        let drops = thread::spawn(move || drop(wait));
        let cancels = thread::spawn(move || token.cancel());
        drops.join().unwrap();
        cancels.join().unwrap();
        assert!(awaiter.wakes() <= 1);
        assert_eq!(Arc::strong_count(&awaiter), 1, "no waker is left");
    });
}

/// A child and its parent are cancelled at the same time: whoever waits for the child is woken once.
#[test]
fn cancel_races_cancel_of_the_child() {
    check(None, || {
        let token = CancellationToken::new();
        let child = token.child_token();
        let awaiter = Arc::new(Awaiter::default());
        let mut wait = child.cancelled();
        assert!(poll(&mut wait, &awaiter).is_pending());
        let first = thread::spawn(move || token.cancel());
        let second = thread::spawn(move || child.cancel());
        first.join().unwrap();
        second.join().unwrap();
        assert_eq!(awaiter.wakes(), 1, "woken once");
        assert!(poll(&mut wait, &awaiter).is_ready());
    });
}
