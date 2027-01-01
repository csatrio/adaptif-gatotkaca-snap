//! The cancellation token.

use std::future::Future;
use std::pin::pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::task::{Context, Poll, Wake, Waker};

use adaptif_gatotkaca_snap::CancellationToken;
use adaptif_gatotkaca_snap::testing;

#[derive(Default)]
struct Wakes(AtomicUsize);

impl Wake for Wakes {
    fn wake(self: Arc<Self>) {
        self.0.fetch_add(1, Ordering::SeqCst);
    }
}

#[test]
fn cancelling_reaches_clones_and_descendants_only() {
    let root = CancellationToken::new();
    let child = root.child_token();
    let grandchild = child.child_token();
    let sibling = root.child_token();
    child.clone().cancel();
    assert!(child.is_cancelled() && grandchild.is_cancelled());
    assert!(!root.is_cancelled() && !sibling.is_cancelled());
    root.cancel();
    root.cancel();
    assert!(sibling.is_cancelled());
    assert!(root.child_token().is_cancelled());
}

#[test]
fn a_descendant_is_reached_through_a_token_that_is_gone() {
    let root = CancellationToken::new();
    let grandchild = root.child_token().child_token();
    root.cancel();
    assert!(grandchild.is_cancelled());
}

#[test]
fn waiting_futures_are_woken_once_and_forgotten_when_dropped() {
    let token = CancellationToken::new();
    let wakes = Arc::new(Wakes::default());
    let waker = Waker::from(wakes.clone());
    let mut cx = Context::from_waker(&waker);
    let mut first = pin!(token.cancelled());
    assert!(first.as_mut().poll(&mut cx).is_pending());
    assert!(first.as_mut().poll(&mut cx).is_pending());
    {
        let dropped = pin!(token.cancelled());
        assert!(dropped.poll(&mut cx).is_pending());
    }
    token.cancel();
    assert_eq!(wakes.0.load(Ordering::SeqCst), 1);
    assert_eq!(first.as_mut().poll(&mut cx), Poll::Ready(()));
    assert_eq!(pin!(token.cancelled()).poll(&mut cx), Poll::Ready(()));
}

#[test]
fn children_that_are_gone_do_not_pile_up() {
    let token = CancellationToken::new();
    let kept = token.child_token();
    for _ in 0..10_000 {
        drop(token.child_token());
    }
    assert!(testing::children(&token) < 16, "{}", testing::children(&token));
    token.cancel();
    assert!(kept.is_cancelled());
}

/// The shutdown of a runtime goes through here: it must reach everybody, and come back.
#[test]
fn a_waker_that_panics_keeps_nobody_from_being_woken() {
    struct Panics;
    impl Wake for Panics {
        fn wake(self: Arc<Self>) {
            panic!("on purpose");
        }
    }
    let root = CancellationToken::new();
    let child = root.child_token();
    let wakes = Arc::new(Wakes::default());
    let mut waiting = Vec::new();
    for token in [&root, &child] {
        for waker in [Waker::from(Arc::new(Panics)), Waker::from(wakes.clone())] {
            let mut cancelled = Box::pin(token.cancelled());
            assert!(cancelled.as_mut().poll(&mut Context::from_waker(&waker)).is_pending());
            waiting.push(cancelled);
        }
    }
    root.cancel();
    assert!(child.is_cancelled());
    assert_eq!(wakes.0.load(Ordering::SeqCst), 2);
}

/// Each token keeps its parent: a long line of them must not be dropped one inside the other, on the stack.
#[test]
fn a_long_line_of_descendants_is_dropped_without_a_deep_stack() {
    let root = CancellationToken::new();
    let mut last = root.child_token();
    for _ in 0..200_000 {
        last = last.child_token();
    }
    drop(root);
    drop(last);
}
