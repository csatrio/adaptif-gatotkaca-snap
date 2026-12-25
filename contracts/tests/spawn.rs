//! The traits can be implemented and used with the standard library alone.

use std::future::Future;
use std::pin::{Pin, pin};
use std::task::{Context, Poll, Waker};

use adaptif_gatotkaca_snap_contracts::task::{JoinError, Spawn, TaskHandle};

/// Runs each task to completion inside `spawn`. Enough for futures that never wait.
struct Inline;

struct Done<T>(Option<Result<T, JoinError>>);

// `Done` never pins its output.
impl<T> Unpin for Done<T> {}

impl<T> TaskHandle for Done<T> {
    fn abort(&self) {}

    fn is_finished(&self) -> bool {
        true
    }
}

impl<T> Future for Done<T> {
    type Output = Result<T, JoinError>;

    fn poll(mut self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<Self::Output> {
        match self.0.take() {
            Some(output) => Poll::Ready(output),
            None => Poll::Pending,
        }
    }
}

fn poll_once<F: Future>(future: F) -> Poll<F::Output> {
    pin!(future).poll(&mut Context::from_waker(Waker::noop()))
}

impl Spawn for Inline {
    type JoinHandle<T: Send + 'static> = Done<T>;

    fn spawn<F>(&self, future: F) -> Done<F::Output>
    where
        F: Future + Send + 'static,
        F::Output: Send + 'static,
    {
        match poll_once(future) {
            Poll::Ready(output) => Done(Some(Ok(output))),
            Poll::Pending => Done(Some(Err(JoinError::Cancelled))),
        }
    }
}

#[test]
fn generic_code_spawns_and_joins() {
    fn double(executor: &impl Spawn) -> Poll<Result<u32, JoinError>> {
        let handle = executor.spawn(async { 21 * 2 });
        assert!(handle.is_finished());
        poll_once(handle)
    }
    assert_eq!(double(&Inline), Poll::Ready(Ok(42)));
}

#[test]
fn join_errors_say_what_happened() {
    assert_eq!(JoinError::Cancelled.to_string(), "task was cancelled");
    assert_eq!(JoinError::Panicked.to_string(), "task panicked");
}
