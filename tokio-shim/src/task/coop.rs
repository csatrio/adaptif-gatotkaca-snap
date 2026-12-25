//! The cooperative budget of a task. It is snap's: 128 operations for each poll, as in tokio.

use std::cell::Cell;
use std::marker::PhantomData;
use std::task::{Context, Poll};

use adaptif_gatotkaca_snap::budget;

/// Gives the unit back that [`poll_proceed`] took, unless the operation [made progress](Self::made_progress).
#[derive(Debug)]
#[must_use]
pub struct RestoreOnPending {
    progress: Cell<bool>,
    /// The budget belongs to the thread.
    _thread: PhantomData<*mut ()>,
}

impl RestoreOnPending {
    /// The operation got somewhere: the unit is spent.
    pub fn made_progress(&self) {
        self.progress.set(true);
    }
}

impl Drop for RestoreOnPending {
    fn drop(&mut self) {
        if !self.progress.get() {
            budget::give_back();
        }
    }
}

/// Takes one unit of the budget. With none left the task is woken again and `Pending` returned, which the caller returns too.
pub fn poll_proceed(cx: &mut Context<'_>) -> Poll<RestoreOnPending> {
    budget::poll_proceed(cx).map(|()| RestoreOnPending { progress: Cell::new(false), _thread: PhantomData })
}

/// Whether the task has budget left. `true` outside a task.
pub fn has_budget_remaining() -> bool {
    budget::has_remaining()
}

#[cfg(feature = "time")]
pub(crate) fn with_unconstrained<R>(poll: impl FnOnce() -> R) -> R {
    budget::without(poll)
}

#[cfg(feature = "rt")]
pub use adaptif_gatotkaca_snap::budget::Unconstrained;

/// Polls `inner` without a budget.
#[cfg(feature = "rt")]
pub fn unconstrained<F: Future>(inner: F) -> Unconstrained<F> {
    Unconstrained::new(inner)
}

/// Spends one unit of the budget, and lets other tasks run first if there is none.
#[cfg(feature = "rt")]
pub async fn consume_budget() {
    std::future::poll_fn(budget::poll_proceed).await;
}
