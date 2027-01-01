//! What the threads of a task share its state through, named in one place. Here they are std's. The models of `loom-models/task` compile
//! the other files of this folder with a module of this name that has loom's, which tries every order of the operations on them.

pub(crate) use std::sync::Arc;
pub(crate) use std::sync::atomic::{AtomicUsize, Ordering};
/// Which thread this is, for a future that belongs to one (`local.rs`).
pub(crate) use std::thread;

/// A value that the state word gives to one thread at a time.
pub(crate) struct UnsafeCell<T>(std::cell::UnsafeCell<T>);

/// The value of an [`UnsafeCell`], for as long as this lives. In a model, two of them at a time are a failure.
pub(crate) struct Access<T>(*mut T);

impl<T> UnsafeCell<T> {
    pub(crate) fn new(value: T) -> Self {
        Self(std::cell::UnsafeCell::new(value))
    }

    /// Whoever the state word gives the value to may call this, and use the pointer while the answer lives.
    #[inline]
    pub(crate) fn access(&self) -> Access<T> {
        Access(self.0.get())
    }
}

impl<T> Access<T> {
    #[inline]
    pub(crate) fn ptr(&self) -> *mut T {
        self.0
    }
}
