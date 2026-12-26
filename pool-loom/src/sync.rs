//! loom stand-ins for `pool/src/sync.rs`: the same names, over loom's primitives.

use std::ops::{Deref, DerefMut};

use loom::sync::{Condvar, Mutex};
pub use loom::{
    cell::UnsafeCell,
    sync::{
        Arc,
        atomic::{AtomicBool, AtomicPtr, AtomicU32, AtomicU64, AtomicUsize, fence},
    },
    thread,
};
use std::sync::PoisonError;

/// loom has no clock: in the models, with a zero `keep_alive`, a worker asks to leave once per park.
pub const HAS_CLOCK: bool = false;

loom::thread_local! {
    static WORKER_POOL: std::cell::Cell<usize> = std::cell::Cell::new(0);
}

pub fn set_worker_pool(pool: usize) {
    WORKER_POOL.with(|w| w.set(pool));
}

pub fn worker_pool() -> usize {
    WORKER_POOL.with(std::cell::Cell::get)
}

/// loom's `JoinHandle` cannot tell: the models keep every handle until the shutdown.
pub fn is_finished(_handle: &thread::JoinHandle<()>) -> bool {
    false
}

/// Stands in for `crossbeam_utils::CachePadded`, which `pool/src/sync.rs` gives. The padding means nothing to a model.
#[derive(Debug, Default)]
#[repr(align(128))]
pub struct CachePadded<T>(T);

impl<T> CachePadded<T> {
    pub fn new(value: T) -> Self {
        Self(value)
    }
}

impl<T> Deref for CachePadded<T> {
    type Target = T;

    fn deref(&self) -> &T {
        &self.0
    }
}

impl<T> DerefMut for CachePadded<T> {
    fn deref_mut(&mut self) -> &mut T {
        &mut self.0
    }
}

/// `crossbeam_utils::Backoff` for the models: every step yields to loom's scheduler, which does not run the other thread otherwise.
#[derive(Debug, Default)]
pub struct Backoff;

impl Backoff {
    pub fn new() -> Self {
        Self
    }

    pub fn spin(&self) {
        thread::yield_now();
    }

    pub fn snooze(&self) {
        thread::yield_now();
    }
}

// The one mutex, in the loom models only (the shipped `Parker` is `thread::park`): a flag under a mutex and condvar, because loom
// turns an `unpark` of a thread blocked on a mutex into a spurious mutex wake (and fails), where std just keeps the token.
#[derive(Debug)]
struct Inner {
    token: Mutex<bool>,
    cond: Condvar,
}

#[derive(Debug)]
pub struct Parker(Arc<Inner>);

#[derive(Clone, Debug)]
pub struct Unparker(Arc<Inner>);

impl Parker {
    pub fn new() -> Self {
        Self(Arc::new(Inner { token: Mutex::new(false), cond: Condvar::new() }))
    }

    pub fn unparker(&self) -> Unparker {
        Unparker(self.0.clone())
    }

    /// loom has no timed wait here: a model parks without a limit.
    pub fn park(&self, _timeout: Option<std::time::Duration>) {
        let mut token = self.0.token.lock().unwrap_or_else(PoisonError::into_inner);
        while !*token {
            token = self.0.cond.wait(token).unwrap_or_else(PoisonError::into_inner);
        }
        *token = false;
    }
}

impl Default for Parker {
    fn default() -> Self {
        Self::new()
    }
}

impl Unparker {
    pub fn unpark(&self) {
        *self.0.token.lock().unwrap_or_else(PoisonError::into_inner) = true;
        self.0.cond.notify_one();
    }
}
