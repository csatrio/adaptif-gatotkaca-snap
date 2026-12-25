//! Spawning tasks and controlling them.

use std::any::Any;
use std::error::Error;
use std::fmt;
use std::future::Future;
use std::sync::{Mutex, PoisonError};

/// Why a task produced no output: it was cancelled, or it panicked.
pub struct JoinError {
    /// What the task panicked with; `None` for a cancelled task. The lock is never contended: it only makes the error `Sync`,
    /// which the payload alone is not.
    panic: Option<Mutex<Box<dyn Any + Send>>>,
}

impl JoinError {
    /// The task was aborted, or refused because its executor had shut down.
    pub fn cancelled() -> Self {
        Self { panic: None }
    }

    /// The task panicked with `payload`.
    pub fn panicked(payload: Box<dyn Any + Send>) -> Self {
        Self { panic: Some(Mutex::new(payload)) }
    }

    /// Whether the task was cancelled.
    pub fn is_cancelled(&self) -> bool {
        self.panic.is_none()
    }

    /// Whether the task panicked.
    pub fn is_panic(&self) -> bool {
        self.panic.is_some()
    }

    /// What the task panicked with, as `std::thread::JoinHandle::join` gives it, or the error back if it was cancelled.
    pub fn try_into_panic(self) -> Result<Box<dyn Any + Send>, Self> {
        self.panic.map(|payload| payload.into_inner().unwrap_or_else(PoisonError::into_inner)).ok_or_else(Self::cancelled)
    }
}

impl fmt::Debug for JoinError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(if self.is_panic() { "JoinError::Panicked(..)" } else { "JoinError::Cancelled" })
    }
}

impl fmt::Display for JoinError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(if self.is_panic() { "task panicked" } else { "task was cancelled" })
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
