//! The handles of a spawned task.

use std::fmt;
use std::pin::Pin;
use std::task::{Context, Poll, ready};

use adaptif_gatotkaca_snap::contracts::task::TaskHandle;

use super::JoinError;
use super::coop::poll_proceed;

/// Which task, among those of its runtime.
#[derive(Debug, Clone, Copy, Hash, PartialEq, Eq)]
pub struct Id(u64);

impl fmt::Display for Id {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.0.fmt(f)
    }
}

/// Awaits a task. Dropping it lets the task run on.
pub struct JoinHandle<T>(adaptif_gatotkaca_snap::JoinHandle<T>);

impl<T> JoinHandle<T> {
    pub(crate) fn new(handle: adaptif_gatotkaca_snap::JoinHandle<T>) -> Self {
        Self(handle)
    }

    /// Cancels the task. One that has finished keeps its output.
    pub fn abort(&self) {
        TaskHandle::abort(&self.0);
    }

    /// Whether the task has ended.
    pub fn is_finished(&self) -> bool {
        TaskHandle::is_finished(&self.0)
    }

    /// A handle that can only cancel the task.
    #[must_use = "abort handles do nothing unless `.abort` is called"]
    pub fn abort_handle(&self) -> AbortHandle {
        AbortHandle(self.0.abort_handle())
    }

    /// Which task it is.
    pub fn id(&self) -> Id {
        Id(self.0.id())
    }
}

impl<T> Future for JoinHandle<T> {
    type Output = Result<T, JoinError>;

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let coop = ready!(poll_proceed(cx));
        let output = ready!(Pin::new(&mut self.0).poll(cx));
        coop.made_progress();
        Poll::Ready(output.map_err(|error| JoinError::new(self.id(), error)))
    }
}

impl<T> fmt::Debug for JoinHandle<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("JoinHandle").field("id", &self.id()).finish()
    }
}

/// Cancels a task, without awaiting it.
#[derive(Clone)]
pub struct AbortHandle(adaptif_gatotkaca_snap::AbortHandle);

impl AbortHandle {
    /// Cancels the task. One that has finished keeps its output.
    pub fn abort(&self) {
        self.0.abort();
    }

    /// Whether the task has ended.
    pub fn is_finished(&self) -> bool {
        self.0.is_finished()
    }

    /// Which task it is.
    pub fn id(&self) -> Id {
        Id(self.0.id())
    }
}

impl fmt::Debug for AbortHandle {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("AbortHandle").field("id", &self.id()).finish()
    }
}
