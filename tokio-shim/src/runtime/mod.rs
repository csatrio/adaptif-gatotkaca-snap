//! The runtime: snap's, under tokio's names.

#![forbid(unsafe_code)]

mod builder;
mod handle;

use std::fmt;
use std::io;
use std::marker::PhantomData;
use std::time::Duration;

use adaptif_gatotkaca_snap::SnapRuntime;

use crate::task::JoinHandle;

pub use builder::Builder;
pub use handle::{EnterGuard, Handle, Id, RuntimeMetrics, TryCurrentError};

/// Where a runtime polls its tasks.
#[derive(Debug, PartialEq, Eq)]
#[non_exhaustive]
pub enum RuntimeFlavor {
    /// On the thread that is in `block_on`.
    CurrentThread,
    /// On a pool.
    MultiThread,
}

/// The index of the worker this thread is, `None` outside a runtime.
pub fn worker_index() -> Option<usize> {
    let handle = adaptif_gatotkaca_snap::SnapHandle::try_current()?;
    // The thread that runs a current-thread runtime is its one worker, also between two tasks.
    handle.current_worker().or_else(|| handle.is_driven_here().then_some(0))
}

/// A runtime. Dropping it cancels its tasks and waits until the polls and blocking calls that were running have returned.
pub struct Runtime {
    /// `None` once a shutdown consumed it.
    snap: Option<SnapRuntime>,
    handle: Handle,
}

impl Runtime {
    fn from_snap(snap: SnapRuntime) -> Self {
        Self { handle: Handle::new(snap.handle()), snap: Some(snap) }
    }

    /// A runtime with a worker for each CPU.
    ///
    /// # Errors
    ///
    /// The system's error if it refuses a thread.
    #[cfg(feature = "rt-multi-thread")]
    pub fn new() -> io::Result<Self> {
        Builder::new_multi_thread().enable_all().build()
    }

    /// A handle that spawns work here from any thread.
    pub fn handle(&self) -> &Handle {
        &self.handle
    }

    /// Runs `future` as a task.
    pub fn spawn<F>(&self, future: F) -> JoinHandle<F::Output>
    where
        F: Future + Send + 'static,
        F::Output: Send + 'static,
    {
        self.handle.spawn(future)
    }

    /// Runs `func`, which may block, on the blocking pool.
    pub fn spawn_blocking<F, R>(&self, func: F) -> JoinHandle<R>
    where
        F: FnOnce() -> R + Send + 'static,
        R: Send + 'static,
    {
        self.handle.spawn_blocking(func)
    }

    /// Blocks this thread until `future` completes.
    ///
    /// # Panics
    ///
    /// Panics on a worker of a runtime.
    #[track_caller]
    pub fn block_on<F: Future>(&self, future: F) -> F::Output {
        let Some(snap) = &self.snap else { unreachable!("only a shutdown takes it, and consumes the runtime") };
        snap.block_on(future)
    }

    /// Makes this the runtime of the thread until the guard is dropped.
    pub fn enter(&self) -> EnterGuard<'_> {
        self.handle.enter()
    }

    /// Cancels the tasks, and waits at most `duration` for the polls and blocking calls that are running.
    pub fn shutdown_timeout(mut self, duration: Duration) {
        let Some(snap) = self.snap.take() else { return };
        snap.stop_and_wait(Some(duration));
    }

    /// Cancels the tasks and waits for nothing.
    pub fn shutdown_background(self) {
        self.shutdown_timeout(Duration::ZERO);
    }

    /// A few numbers about the runtime.
    pub fn metrics(&self) -> RuntimeMetrics {
        self.handle.metrics()
    }
}

impl Drop for Runtime {
    fn drop(&mut self) {
        if let Some(snap) = self.snap.take() {
            snap.stop_and_wait(None);
        }
    }
}

impl fmt::Debug for Runtime {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Runtime").field("handle", &self.handle).finish_non_exhaustive()
    }
}

/// A runtime of one thread, whose tasks need not be `Send`. It stays on the thread that made it.
#[derive(Debug)]
pub struct LocalRuntime {
    runtime: Runtime,
    _thread: PhantomData<*mut ()>,
}

impl LocalRuntime {
    /// A runtime of the calling thread.
    ///
    /// # Errors
    ///
    /// The system's error if it refuses a thread.
    pub fn new() -> io::Result<Self> {
        Ok(Self { runtime: Builder::new_current_thread().enable_all().build()?, _thread: PhantomData })
    }

    /// A handle that spawns work here from any thread.
    pub fn handle(&self) -> &Handle {
        self.runtime.handle()
    }

    /// Runs a future that is not `Send` as a task.
    pub fn spawn_local<F>(&self, future: F) -> JoinHandle<F::Output>
    where
        F: Future + 'static,
        F::Output: 'static,
    {
        JoinHandle::new(self.handle().snap().spawn_here(future))
    }

    /// Runs `future`, and the tasks, until `future` completes.
    #[track_caller]
    pub fn block_on<F: Future>(&self, future: F) -> F::Output {
        self.runtime.block_on(future)
    }
}
