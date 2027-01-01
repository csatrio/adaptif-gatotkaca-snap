//! The cooperative budget: how many operations a poll may do before its task has to let others run.

use std::cell::Cell;
use std::future::Future;
use std::pin::Pin;
use std::task::{Context, Poll};

use crate::primitives::thread_local;

/// Operations in one poll, as in tokio.
const PER_POLL: u8 = 128;

thread_local! {
    /// What the poll on this thread has left. `None`: no budget, outside a task or in [`Unconstrained`].
    static LEFT: Cell<Option<u8>> = const { Cell::new(None) };
}

/// Sets the budget of this thread, and puts the old one back when dropped.
struct Restore(Option<u8>);

impl Drop for Restore {
    fn drop(&mut self) {
        LEFT.set(self.0);
    }
}

/// Runs one poll with a full budget.
pub(crate) fn with_full<R>(poll: impl FnOnce() -> R) -> R {
    let _restore = Restore(LEFT.replace(Some(PER_POLL)));
    poll()
}

/// Runs `poll` without a budget, whatever the task around it has left.
pub fn without<R>(poll: impl FnOnce() -> R) -> R {
    let _restore = Restore(LEFT.replace(None));
    poll()
}

/// Whether the poll may go on. `true` where there is no budget.
pub fn has_remaining() -> bool {
    LEFT.get() != Some(0)
}

/// Takes one operation from the budget. If none is left the task is woken again and `Pending` returned: the caller returns it too, and
/// the operation is done in a later poll.
///
/// An operation that then has to wait gives its unit back with [`give_back`]: only progress counts.
pub fn poll_proceed(cx: &mut Context<'_>) -> Poll<()> {
    match LEFT.get() {
        None => Poll::Ready(()),
        Some(0) => {
            cx.waker().wake_by_ref();
            Poll::Pending
        }
        Some(left) => {
            LEFT.set(Some(left - 1));
            Poll::Ready(())
        }
    }
}

/// Undoes one [`poll_proceed`], for an operation that made no progress.
pub fn give_back() {
    if let Some(left) = LEFT.get() {
        LEFT.set(Some(left.saturating_add(1).min(PER_POLL)));
    }
}

/// A future polled without a budget.
///
/// The future is boxed: pinning it in place would need unsafe code.
#[must_use = "futures do nothing unless polled"]
#[derive(Debug)]
pub struct Unconstrained<F>(Pin<Box<F>>);

impl<F: Future> Unconstrained<F> {
    /// Wraps `future`.
    pub fn new(future: F) -> Self {
        Self(Box::pin(future))
    }
}

impl<F: Future> Future for Unconstrained<F> {
    type Output = F::Output;

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<F::Output> {
        without(|| self.0.as_mut().poll(cx))
    }
}

/// Completes at the second poll: the other tasks of the queue run first.
#[must_use = "futures do nothing unless polled"]
#[derive(Debug, Default)]
pub struct YieldNow(bool);

impl Future for YieldNow {
    type Output = ();

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()> {
        if self.0 {
            return Poll::Ready(());
        }
        self.0 = true;
        cx.waker().wake_by_ref();
        Poll::Pending
    }
}
