//! A future that only one thread may touch, whatever thread its task's runnable ends up on.

use std::future::Future;
use std::mem::ManuallyDrop;
use std::pin::Pin;
use std::task::{Context, Poll};

use super::sync::thread::{self, ThreadId};

pub(crate) struct Local<M, F> {
    state: State<M, F>,
}

enum State<M, F> {
    /// Not polled yet. `None` only while the future is being made, or if that panicked.
    Make(Option<M>),
    /// Made, by the thread it belongs to.
    Made { thread: ThreadId, future: ManuallyDrop<F> },
}

impl<M, F> Local<M, F>
where
    M: FnOnce() -> F,
    F: Future,
{
    pub(crate) fn new(make: M) -> Self {
        Self { state: State::Make(Some(make)) }
    }

    /// For a future that exists already, on the calling thread.
    pub(crate) fn here(future: F) -> Self {
        Self { state: State::Made { thread: thread::current().id(), future: ManuallyDrop::new(future) } }
    }
}

impl<M, F> Future for Local<M, F>
where
    M: FnOnce() -> F,
    F: Future,
{
    type Output = F::Output;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<F::Output> {
        // SAFETY: nothing is moved out of `self` but `make`, which is never pinned. A made future stays where it is until `Drop` drops
        // it in place, and `Local` is `Unpin` only if `F` is (it holds one).
        let this = unsafe { self.get_unchecked_mut() };
        if let State::Make(make) = &mut this.state {
            let Some(make) = make.take() else { unreachable!("polled again after its future could not be made") };
            this.state = State::Made { thread: thread::current().id(), future: ManuallyDrop::new(make()) };
        }
        let State::Made { thread, future } = &mut this.state else { unreachable!("made just above") };
        assert!(*thread == thread::current().id(), "local task polled by a thread that is not its own");
        // SAFETY: as above, the future does not move.
        unsafe { Pin::new_unchecked(&mut **future) }.poll(cx)
    }
}

impl<M, F> Drop for Local<M, F> {
    fn drop(&mut self) {
        if let State::Made { thread, future } = &mut self.state {
            assert!(*thread == thread::current().id(), "local task dropped by a thread that is not its own");
            // SAFETY: dropped once, here, in place, on the thread it belongs to.
            unsafe { ManuallyDrop::drop(future) };
        }
    }
}
