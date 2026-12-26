//! The primitives of the crate: std's, and the padding and the backoff of `crossbeam-utils`. No mutex.
//!
//! The loom models (`pool-loom/`) build the files of this crate against their own `sync` module, with the same names over
//! loom's types. So the other modules take these items from here, not from `std` directly, and a name added here is added there too.

pub use std::{
    sync::{
        Arc,
        atomic::{AtomicBool, AtomicPtr, AtomicU32, AtomicU64, AtomicUsize, fence},
    },
    thread,
};

/// Paces a wait for another thread (it is in the middle of a two-step operation, or about to publish work): `spin` backs off
/// exponentially, `snooze` does too and then yields the thread.
pub use crossbeam_utils::Backoff;
/// Keeps a value on cache lines of its own, so that a write to it does not slow the readers of its neighbours.
pub use crossbeam_utils::CachePadded;

/// Whether time passes. loom has no clock, so its stand-in says no.
pub const HAS_CLOCK: bool = true;

thread_local! {
    /// On a worker thread of a blocking pool, the address of its pool (0 elsewhere).
    static WORKER_POOL: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

/// Mark the calling thread as a worker of the pool at address `pool`.
pub fn set_worker_pool(pool: usize) {
    WORKER_POOL.with(|w| w.set(pool));
}

/// The address of the pool the calling thread is a worker of, or 0. Compared, never dereferenced.
pub fn worker_pool() -> usize {
    WORKER_POOL.with(std::cell::Cell::get)
}

/// Whether the thread of `handle` has finished.
#[inline]
pub fn is_finished(handle: &thread::JoinHandle<()>) -> bool {
    handle.is_finished()
}

/// Parks the thread that created it (`std::thread::park`, a futex on Linux).
#[derive(Debug)]
pub struct Parker(thread::Thread);

/// Wakes a [`Parker`]; a wake before the park is kept (one token).
#[derive(Clone, Debug)]
pub struct Unparker(thread::Thread);

impl Parker {
    /// The parker of the calling thread.
    pub fn new() -> Self {
        Self(thread::current())
    }

    /// What wakes it.
    pub fn unparker(&self) -> Unparker {
        Unparker(self.0.clone())
    }

    /// Park for at most `timeout`. May return early.
    pub fn park(&self, timeout: Option<std::time::Duration>) {
        match timeout {
            Some(d) => thread::park_timeout(d),
            None => thread::park(),
        }
    }
}

impl Default for Parker {
    fn default() -> Self {
        Self::new()
    }
}

impl Unparker {
    /// Wake the parker's thread, now or at its next park.
    #[inline]
    pub fn unpark(&self) {
        self.0.unpark();
    }
}

/// `std::cell::UnsafeCell` with the `with` / `with_mut` access that loom's cell also has, so the queues read the same against either.
#[derive(Debug)]
pub struct UnsafeCell<T>(std::cell::UnsafeCell<T>);

impl<T> UnsafeCell<T> {
    /// A cell that holds `data`.
    pub fn new(data: T) -> Self {
        Self(std::cell::UnsafeCell::new(data))
    }

    /// A pointer to read through. The caller answers for the access.
    #[inline]
    pub fn with<R>(&self, f: impl FnOnce(*const T) -> R) -> R {
        f(self.0.get())
    }

    /// A pointer to write through. The caller answers for the access.
    #[inline]
    pub fn with_mut<R>(&self, f: impl FnOnce(*mut T) -> R) -> R {
        f(self.0.get())
    }
}
