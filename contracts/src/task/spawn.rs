//! Starting tasks.

use std::future::Future;

use super::{JoinError, TaskHandle};

/// An executor of `Send` futures.
pub trait Spawn: Send + Sync {
    /// Resolves to the task's output.
    type JoinHandle<T: Send + 'static>: TaskHandle + Future<Output = Result<T, JoinError>> + Send + 'static;

    /// Runs `future` as a task.
    fn spawn<F>(&self, future: F) -> Self::JoinHandle<F::Output>
    where
        F: Future + Send + 'static,
        F::Output: Send + 'static;
}
