//! The handles of a spawned task.

use std::fmt;
use std::future::Future;
use std::marker::PhantomData;
use std::pin::Pin;
use std::ptr::NonNull;
use std::task::{Context, Poll};

use adaptif_gatotkaca_snap_contracts::task::TaskHandle;

use crate::JoinError;
use crate::raw::{self, Header, Joined};

/// Awaits the output of a task. Dropping it lets the task run on.
pub struct JoinHandle<T> {
    ptr: NonNull<Header>,
    /// The output was handed out: another poll is a mistake of the caller.
    done: bool,
    _output: PhantomData<T>,
}

// SAFETY: through the handle a thread can take or drop the output, which `T: Send` allows. The rest of the task is shared by design.
unsafe impl<T: Send> Send for JoinHandle<T> {}
// SAFETY: a shared handle can only cancel the task and read its state.
unsafe impl<T: Send> Sync for JoinHandle<T> {}
// The handle is a pointer: what it points to does not move with it.
impl<T> Unpin for JoinHandle<T> {}

impl<T> JoinHandle<T> {
    /// # Safety
    /// The task has the `HANDLE` flag for this handle, and its output is a `T`.
    pub(crate) unsafe fn from_ptr(ptr: NonNull<Header>) -> Self {
        Self { ptr, done: false, _output: PhantomData }
    }

    fn header(&self) -> &Header {
        // SAFETY: the handle keeps the task.
        unsafe { self.ptr.as_ref() }
    }

    /// Cancels the task. A task that is being polled ends with that poll, and keeps its output if the poll gives one.
    pub fn abort(&self) {
        // SAFETY: the handle keeps the task.
        unsafe { raw::cancel(self.ptr) };
    }

    /// Whether the task has ended and its future is gone.
    pub fn is_finished(&self) -> bool {
        self.header().is_finished()
    }

    /// The id the task was made with.
    pub fn id(&self) -> u64 {
        self.header().id()
    }

    /// A handle that can only cancel the task.
    pub fn abort_handle(&self) -> AbortHandle {
        // SAFETY: the join handle keeps the task meanwhile; the new handle owns the reference counted here.
        unsafe { raw::add_reference(self.ptr) };
        AbortHandle(self.ptr)
    }
}

impl<T> Future for JoinHandle<T> {
    type Output = Result<T, JoinError>;

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        assert!(!self.done, "`JoinHandle` polled after completion");
        let mut output: Option<Self::Output> = None;
        // SAFETY: `&mut self` makes it one call at a time, `done` keeps it from being called after it was ready, and `output` has the
        // type the task was made with.
        let joined = unsafe { raw::poll_join(self.ptr, (&raw mut output).cast(), cx) };
        let Poll::Ready(joined) = joined else { return Poll::Pending };
        self.done = true;
        Poll::Ready(match (joined, output) {
            (Joined::Output, Some(output)) => output,
            _ => Err(self.header().refusal().cloned().map_or_else(JoinError::cancelled, JoinError::refused)),
        })
    }
}

impl<T> Drop for JoinHandle<T> {
    fn drop(&mut self) {
        // SAFETY: the handle goes, and this is its last use.
        unsafe { raw::detach(self.ptr) };
    }
}

impl<T> TaskHandle for JoinHandle<T> {
    fn abort(&self) {
        Self::abort(self);
    }

    fn is_finished(&self) -> bool {
        Self::is_finished(self)
    }
}

impl<T> fmt::Debug for JoinHandle<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("JoinHandle").field("id", &self.id()).field("finished", &self.is_finished()).finish()
    }
}

/// Cancels a task, without awaiting it. Holding one does not keep the task running or its output.
pub struct AbortHandle(NonNull<Header>);

// SAFETY: the handle can only cancel the task and read its state, which any thread may do.
unsafe impl Send for AbortHandle {}
// SAFETY: as above.
unsafe impl Sync for AbortHandle {}

impl AbortHandle {
    /// Cancels the task, as [`JoinHandle::abort`] does.
    pub fn abort(&self) {
        // SAFETY: the handle is a reference to the task.
        unsafe { raw::cancel(self.0) };
    }

    /// Whether the task has ended and its future is gone.
    pub fn is_finished(&self) -> bool {
        // SAFETY: as above.
        unsafe { self.0.as_ref() }.is_finished()
    }

    /// The id the task was made with.
    pub fn id(&self) -> u64 {
        // SAFETY: as above.
        unsafe { self.0.as_ref() }.id()
    }
}

impl Clone for AbortHandle {
    fn clone(&self) -> Self {
        // SAFETY: this handle keeps the task meanwhile; the clone owns the reference counted here.
        unsafe { raw::add_reference(self.0) };
        Self(self.0)
    }
}

impl Drop for AbortHandle {
    fn drop(&mut self) {
        // SAFETY: the handle gives up its own reference.
        unsafe { raw::release_waker(self.0) };
    }
}

impl fmt::Debug for AbortHandle {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("AbortHandle").field("id", &self.id()).field("finished", &self.is_finished()).finish()
    }
}
