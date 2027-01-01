//! What `gatotkaca-snap-task/src/sync.rs` names, with loom's types.

pub(crate) use loom::sync::Arc;
pub(crate) use loom::sync::atomic::{AtomicUsize, Ordering};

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
