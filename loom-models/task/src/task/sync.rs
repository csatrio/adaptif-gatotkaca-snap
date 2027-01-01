//! What `gatotkaca-snap-core/src/task/sync.rs` names, with loom's types.

pub(crate) use loom::sync::atomic::{AtomicUsize, Ordering};
/// std's, and not loom's: an executor gives its own `Arc` as the schedule (`loom-models/executor`), and the count of a schedule is no part
/// of the task's protocol. The rig counts its owners: a task that is not freed fails its model all the same.
pub(crate) use std::sync::Arc;

/// Loom's threads are all one thread of the system: std's `current` would say so.
pub(crate) mod thread {
    pub(crate) use loom::thread::{ThreadId, current};
}

/// Loom's cell: it fails the model when two threads have the value at a time.
pub(crate) struct UnsafeCell<T>(loom::cell::UnsafeCell<T>);

pub(crate) struct Access<T>(loom::cell::MutPtr<T>);

impl<T> UnsafeCell<T> {
    pub(crate) fn new(value: T) -> Self {
        Self(loom::cell::UnsafeCell::new(value))
    }

    pub(crate) fn access(&self) -> Access<T> {
        Access(self.0.get_mut())
    }
}

impl<T> Access<T> {
    pub(crate) fn ptr(&self) -> *mut T {
        self.0.with(|ptr| ptr)
    }
}
