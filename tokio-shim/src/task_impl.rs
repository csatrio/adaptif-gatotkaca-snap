//! The handles of snap's tasks.

#![forbid(unsafe_code)]

use std::pin::Pin;
use std::task::{Context, Poll};

use adaptif_gatotkaca_snap::contracts::task::TaskHandle;
use adaptif_gatotkaca_snap::{AbortHandle, JoinHandle};
use adaptif_gatotkaca_tokio_shim::backend::{AbortHandleImpl, JoinHandleImpl, TaskError};

/// Awaits a task of snap's.
pub struct Join<T>(pub(crate) JoinHandle<T>);

impl<T> JoinHandleImpl<T> for Join<T> {
    type AbortHandle = Abort;

    fn abort(&self) {
        TaskHandle::abort(&self.0);
    }

    fn is_finished(&self) -> bool {
        TaskHandle::is_finished(&self.0)
    }

    fn abort_handle(&self) -> Abort {
        Abort(self.0.abort_handle())
    }

    fn id(&self) -> u64 {
        self.0.id()
    }
}

impl<T> Future for Join<T> {
    type Output = Result<T, TaskError>;

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        Pin::new(&mut self.0).poll(cx).map_err(|error| match error.try_into_panic() {
            Ok(payload) => TaskError::Panicked(payload),
            Err(error) => TaskError::Cancelled(error.refusal().cloned()),
        })
    }
}

/// Cancels a task of snap's.
#[derive(Clone)]
pub struct Abort(AbortHandle);

impl AbortHandleImpl for Abort {
    fn abort(&self) {
        self.0.abort();
    }

    fn is_finished(&self) -> bool {
        self.0.is_finished()
    }

    fn id(&self) -> u64 {
        self.0.id()
    }
}
