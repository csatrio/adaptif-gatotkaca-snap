//! Control over a task.

/// Control over a spawned task. Dropping the handle detaches the task; it does not cancel it.
pub trait TaskHandle {
    /// Cancels the task. A task that has already finished keeps its output.
    fn abort(&self);

    /// Whether the task has ended, by finishing, being aborted or panicking.
    fn is_finished(&self) -> bool;
}
