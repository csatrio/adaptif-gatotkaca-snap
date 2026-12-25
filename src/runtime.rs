//! The runtime: it owns the threads.

use std::future::Future;
use std::io;
use std::num::NonZeroUsize;
use std::sync::Arc;
use std::thread;
use std::time::{Duration, Instant};

use adaptif_gatotkaca_runtime::runtime::ShutdownResult;
use adaptif_gatotkaca_snap_contracts::config::RuntimeConfig;

use crate::block_on::block_on;
use crate::context;
use crate::executor::{Executor, Flavor};
use crate::handle::SnapHandle;

/// The Gatotkaca Snap runtime. Dropping it shuts it down without waiting.
#[derive(Debug)]
pub struct SnapRuntime {
    handle: SnapHandle,
}

impl SnapRuntime {
    /// A runtime whose tasks run on a pool of threads. By default there is one worker for each CPU.
    ///
    /// # Errors
    ///
    /// The system's error if it refuses a thread.
    pub fn new(config: &RuntimeConfig) -> io::Result<Self> {
        let workers = config.worker_threads.map_or_else(|| thread::available_parallelism().map_or(1, NonZeroUsize::get), NonZeroUsize::get);
        Self::with(Flavor::Pool, workers, config)
    }

    /// A runtime whose tasks run on the thread that is in [`block_on`](Self::block_on), and only during it.
    ///
    /// # Errors
    ///
    /// The system's error if it refuses a thread.
    pub fn current_thread(config: &RuntimeConfig) -> io::Result<Self> {
        Self::with(Flavor::CurrentThread, 1, config)
    }

    fn with(flavor: Flavor, workers: usize, config: &RuntimeConfig) -> io::Result<Self> {
        let executor = Executor::new(flavor, workers, config.max_blocking_threads.map(NonZeroUsize::get))?;
        Ok(Self { handle: SnapHandle::of(executor) })
    }

    /// A handle that spawns work here from any thread.
    pub fn handle(&self) -> SnapHandle {
        self.handle.clone()
    }

    /// Blocks the calling thread until `future` completes.
    ///
    /// # Panics
    ///
    /// Panics on a worker of a runtime, which it would block, except inside `block_in_place`.
    pub fn block_on<F: Future>(&self, future: F) -> F::Output {
        block_on(&self.handle.executor, future)
    }

    /// Refuses new work, cancels the shutdown token, waits up to `timeout` for the tasks to end (`None`: as long as it takes), and
    /// then cancels what is left.
    ///
    /// # Panics
    ///
    /// Panics on a worker of a runtime, which would wait for itself, except inside `block_in_place`.
    pub fn shutdown(&self, timeout: Option<Duration>) -> ShutdownResult {
        assert!(context::worker().is_none_or(|worker| worker.may_block), "cannot shut the runtime down from one of its workers");
        self.shut_down(timeout)
    }

    fn shut_down(&self, timeout: Option<Duration>) -> ShutdownResult {
        let executor: &Arc<Executor> = &self.handle.executor;
        if !executor.close() {
            return ShutdownResult::AlreadyShutDown;
        }
        // A timeout too large for the clock is no limit.
        let deadline = timeout.and_then(|timeout| Instant::now().checked_add(timeout));
        executor.shutdown.cancel();
        let clean = executor.drain(deadline);
        executor.stop(clean);
        if clean { ShutdownResult::Clean } else { ShutdownResult::TimedOut }
    }
}

impl Drop for SnapRuntime {
    fn drop(&mut self) {
        self.shut_down(Some(Duration::ZERO));
    }
}
