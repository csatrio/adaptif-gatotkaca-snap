//! What a thread knows about the runtime it works for.

use std::cell::{Cell, RefCell};

use crate::handle::SnapHandle;
use crate::primitives::thread_local;

thread_local! {
    static CURRENT: RefCell<Option<SnapHandle>> = const { RefCell::new(None) };
    static WORKER: Cell<Option<Worker>> = const { Cell::new(None) };
}

/// The place of a thread that polls tasks.
#[derive(Clone, Copy)]
pub(crate) struct Worker {
    /// Which runtime.
    pub(crate) runtime: u64,
    pub(crate) index: usize,
    pub(crate) kind: Kind,
    /// Inside `block_in_place`: the thread may block.
    pub(crate) may_block: bool,
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum Kind {
    /// A worker, polling a task.
    Polls,
    /// A worker between two tasks: it looks for one, or for events.
    Idle,
    /// Was a worker, and gave its place away in `block_in_place`: leaves after this poll.
    Lent,
    /// The thread of local tasks.
    Pinned,
    /// The thread in `block_on` that runs the queue of a current-thread runtime, between two looks at its own future. Or one of the blocking pool that runs
    /// tasks in the place of workers.
    Drives,
}

pub(crate) fn worker() -> Option<Worker> {
    WORKER.get()
}

/// Sets this thread's place until the guard is dropped.
pub(crate) fn set_worker(worker: Option<Worker>) -> WorkerGuard {
    WorkerGuard(WORKER.replace(worker))
}

/// Changes this thread's place for good, or until an outer guard is dropped.
pub(crate) fn update_worker(change: impl FnOnce(&mut Worker)) {
    if let Some(mut worker) = WORKER.get() {
        change(&mut worker);
        WORKER.set(Some(worker));
    }
}

pub(crate) struct WorkerGuard(Option<Worker>);

impl Drop for WorkerGuard {
    fn drop(&mut self) {
        WORKER.set(self.0);
    }
}

/// The handle of the runtime this thread works for or has entered.
pub(crate) fn current() -> Option<SnapHandle> {
    // The thread-local may be gone already, in the destructor of another one.
    CURRENT.try_with(|current| current.borrow().clone()).ok().flatten()
}

/// Makes `handle` the current one until the guard is dropped.
pub(crate) fn enter(handle: SnapHandle) -> EnterGuard {
    // Without the thread-local, in the destructor of another one, there is nothing to set: a runtime may be dropped there.
    let before = CURRENT.try_with(|current| current.replace(Some(handle))).ok().flatten();
    EnterGuard { before, _thread: std::marker::PhantomData }
}

/// Puts the runtime handle back that was current before. From [`SnapHandle::enter`].
#[must_use = "the runtime is current only while the guard lives"]
#[derive(Debug)]
pub struct EnterGuard {
    before: Option<SnapHandle>,
    /// It belongs to the thread-local of this thread.
    _thread: std::marker::PhantomData<*const ()>,
}

impl Drop for EnterGuard {
    fn drop(&mut self) {
        let before = self.before.take();
        let _ = CURRENT.try_with(|current| {
            // The old value is dropped after the borrow ends: it may be the last handle.
            let left = current.replace(before);
            drop(left);
        });
    }
}
