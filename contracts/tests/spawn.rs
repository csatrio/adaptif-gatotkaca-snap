//! The traits can be implemented and used with the standard library alone.

use std::error::Error;
use std::future::Future;
use std::io;
use std::pin::{Pin, pin};
use std::sync::Arc;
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
            Poll::Pending => Done(Some(Err(JoinError::cancelled()))),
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
    assert!(matches!(double(&Inline), Poll::Ready(Ok(42))));
}

#[test]
fn join_errors_say_what_happened() {
    fn shared<T: Send + Sync + 'static>(error: T) -> T {
        error
    }
    let cancelled = shared(JoinError::cancelled());
    assert!(cancelled.is_cancelled() && !cancelled.is_panic());
    assert_eq!(cancelled.to_string(), "task was cancelled");
    assert!(cancelled.try_into_panic().is_err());

    let refused = shared(JoinError::refused(Arc::new(io::Error::other("no thread"))));
    assert!(refused.is_cancelled() && !refused.is_panic());
    assert_eq!(refused.to_string(), "task was cancelled, as there is no thread for it: no thread");
    assert_eq!(refused.source().map(ToString::to_string).as_deref(), Some("no thread"));
    // It comes back whole.
    let Err(refused) = refused.try_into_panic() else { panic!("it has no payload") };
    assert_eq!(refused.refusal().map(ToString::to_string).as_deref(), Some("no thread"));

    let panicked = JoinError::panicked(Box::new("why"));
    assert!(panicked.is_panic() && !panicked.is_cancelled());
    assert_eq!(panicked.to_string(), "task panicked");
    let payload = panicked.try_into_panic().map(|payload| payload.downcast_ref::<&str>().copied());
    assert!(matches!(payload, Ok(Some("why"))));
}
