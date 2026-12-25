//! Spawning tasks and controlling them.

use std::error::Error;
use std::fmt;
use std::future::Future;

/// Why a task produced no output.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum JoinError {
    /// The task was aborted, or refused because its executor had shut down.
    Cancelled,
    /// The task panicked.
    Panicked,
}

impl fmt::Display for JoinError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::Cancelled => "task was cancelled",
            Self::Panicked => "task panicked",
        })
    }
}

impl Error for JoinError {}

/// Control over a spawned task. Dropping the handle detaches the task; it does not cancel it.
pub trait TaskHandle {
    /// Cancels the task. A task that has already finished keeps its output.
    fn abort(&self);

    /// Whether the task has ended, by finishing, being aborted or panicking.
    fn is_finished(&self) -> bool;
}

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
