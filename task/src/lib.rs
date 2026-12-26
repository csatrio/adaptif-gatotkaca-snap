//! The task of Gatotkaca Snap, for building an executor.
//!
//! A task is a future with its state and its output in one allocation. Creating one gives a [`Runnable`], which polls the future
//! once, and a [`JoinHandle`], which awaits the output. When the future is woken, a new [`Runnable`] is handed to the task's
//! [`Schedule`].
//!
//! Adapted from [`async-task`](https://github.com/smol-rs/async-task). The main differences: dropping the join handle lets the task
//! run on, errors come back as a [`JoinError`], and the state machine is compiled once instead of once per future.

mod cell;
mod handle;
mod local;
mod raw;

use std::future::Future;
use std::sync::Arc;

pub use adaptif_gatotkaca_snap_contracts::task::JoinError;
pub use handle::{AbortHandle, JoinHandle};
pub use raw::{Runnable, Slot};

/// Where the runnables of a task go: the executor's side of it.
pub trait Schedule: Send + Sync + 'static {
    /// Takes a task that is ready to be polled. Dropping the runnable instead of running it cancels the task.
    fn schedule(&self, task: Runnable);

    /// Takes a task that was woken during the poll that just ended, on the thread that polled it. A schedule that goes back to its queue
    /// anyway need not wake anybody.
    fn reschedule(&self, task: Runnable) {
        self.schedule(task);
    }

    /// Called once for each task, when its future is gone: it finished, panicked or was cancelled. It comes before whoever awaits the
    /// task is woken.
    fn release(&self, id: u64) {
        let _ = id;
    }
}

/// Creates a task for `future`. The runnable is the first poll; nothing happens until it is scheduled or run.
pub fn spawn<F>(id: u64, future: F, schedule: Arc<dyn Schedule>) -> (Runnable, JoinHandle<F::Output>)
where
    F: Future + Send + 'static,
    F::Output: Send + 'static,
{
    // SAFETY: the future and its output are `Send`, so any thread may poll and drop them.
    unsafe { cell::allocate(id, future, schedule) }
}

/// Creates a task whose future is not `Send`. `make` builds it at the first poll, and that thread becomes its thread.
///
/// The schedule must send every runnable to one thread. On another one, polling the task fails it with a panic, and dropping it
/// leaks the future: neither touches the future there.
pub fn spawn_local<M, F>(id: u64, make: M, schedule: Arc<dyn Schedule>) -> (Runnable, JoinHandle<F::Output>)
where
    M: FnOnce() -> F + Send + 'static,
    F: Future + 'static,
    F::Output: Send + 'static,
{
    // SAFETY: until the first poll the task holds only `make`, which is `Send`. After it, `Local` lets only the thread of that poll
    // reach the future. The output is `Send`.
    unsafe { cell::allocate(id, local::Local::new(make), schedule) }
}

/// Creates a task for a future that is not `Send` and stays on the calling thread. The rules are those of [`spawn_local`]; the
/// output may be thread-bound too, since the join handle then cannot leave the thread either.
pub fn spawn_here<F>(id: u64, future: F, schedule: Arc<dyn Schedule>) -> (Runnable, JoinHandle<F::Output>)
where
    F: Future + 'static,
    F::Output: 'static,
{
    // SAFETY: `Local` lets only the calling thread reach the future. An output that is not `Send` is written on this thread, and
    // taken or dropped through the join handle, which is `Send` only if the output is, or by the poll that made it.
    unsafe { cell::allocate(id, local::Local::<fn() -> F, F>::here(future), schedule) }
}
