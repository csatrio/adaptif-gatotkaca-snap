//! The runtime: it owns the threads.

use std::future::Future;
use std::io;
use std::num::NonZeroUsize;
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::{Duration, Instant};

use adaptif_gatotkaca_runtime::runtime::ShutdownResult;
use gatotkaca_snap_contracts::config::RuntimeConfig;
use gatotkaca_snap_core::timer::TimerThread;

use crate::block_on::block_on;
use crate::context;
use crate::executor::{Executor, Flavor};
use crate::handle::SnapHandle;
use crate::sync::lock;

/// The Gatotkaca Snap runtime. Dropping it shuts it down without waiting.
#[derive(Debug)]
pub struct SnapRuntime {
    handle: SnapHandle,
    /// `None` once they were joined.
    threads: Mutex<Option<Threads>>,
}

/// Those that belong to no pool.
#[derive(Debug)]
struct Threads {
    timer: TimerThread,
    /// The one that waits for I/O and signals when no other does.
    admin: thread::JoinHandle<()>,
}

impl SnapRuntime {
    /// A runtime whose tasks run on a pool of threads, started with the first task. By default there is one worker for each
    /// CPU; [`worker_threads`](RuntimeConfig::worker_threads) sets another number.
    ///
    /// # Errors
    ///
    /// The system's error if it refuses a thread.
    pub fn new(config: &RuntimeConfig) -> io::Result<Self> {
        let workers = config.worker_threads.map_or_else(|| thread::available_parallelism().map_or(1, NonZeroUsize::get), NonZeroUsize::get);
        Self::with(Flavor::Pool, workers, config)
    }

    /// A runtime whose tasks run on the thread that is in [`block_on`](Self::block_on), and only during it. It has one worker:
    /// [`worker_threads`](RuntimeConfig::worker_threads) is not used.
    ///
    /// # Errors
    ///
    /// The system's error if it refuses a thread.
    pub fn current_thread(config: &RuntimeConfig) -> io::Result<Self> {
        Self::with(Flavor::CurrentThread, 1, config)
    }

    fn with(flavor: Flavor, workers: usize, config: &RuntimeConfig) -> io::Result<Self> {
        let timer = TimerThread::start("snap-timer")?;
        let executor = Executor::new(flavor, workers, config.max_blocking_threads.map(NonZeroUsize::get), timer.timers().clone())?;
        let reactor = executor.reactor.clone();
        let admin = thread::Builder::new().name("snap-admin".into()).spawn(move || reactor.run())?;
        Ok(Self { handle: SnapHandle::of(executor), threads: Mutex::new(Some(Threads { timer, admin })) })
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
        assert!(SnapHandle::may_block(), "cannot shut the runtime down from one of its workers");
        self.shut_down(timeout)
    }

    /// Shuts the runtime down without a grace period, as dropping it does, and then waits up to `timeout` until the polls and blocking calls
    /// that were running have returned, so that no code of a task runs any more. On a worker of a runtime, which might wait for itself, it
    /// does not wait.
    pub fn stop_and_wait(&self, timeout: Option<Duration>) {
        let deadline = timeout.and_then(|timeout| Instant::now().checked_add(timeout));
        self.shut_down(Some(Duration::ZERO));
        if SnapHandle::may_block() {
            self.handle.executor.drain(deadline);
        }
    }

    fn shut_down(&self, timeout: Option<Duration>) -> ShutdownResult {
        let executor: &Arc<Executor> = &self.handle.executor;
        if !executor.close() {
            return ShutdownResult::AlreadyShutDown;
        }
        // For the destructors of the futures that are dropped here: they may look for their runtime.
        let _current = context::enter(self.handle.clone());
        // A timeout too large for the clock is no limit.
        let deadline = timeout.and_then(|timeout| Instant::now().checked_add(timeout));
        executor.reactor.refuse_registrations();
        executor.shutdown.cancel();
        let clean = executor.drain(deadline);
        executor.stop(clean);
        // Last, so that I/O and timers work while the tasks flush. Neither thread has anything to wait for, so they end at once.
        executor.reactor.stop();
        // Not under the lock: the wakers of timers are foreign code.
        let threads = lock(&self.threads).take();
        if let Some(Threads { timer, admin }) = threads {
            drop(timer);
            // In a waker that this thread wakes in its turn to poll, the admin thread may be waiting for that turn: it ends right after.
            if admin.thread().id() != thread::current().id() && !executor.reactor.is_polled_here() {
                // It catches what a waker panics with, and has nothing else to tell.
                let _ = admin.join();
            }
        }
        if clean { ShutdownResult::Clean } else { ShutdownResult::TimedOut }
    }
}

impl Drop for SnapRuntime {
    fn drop(&mut self) {
        self.shut_down(Some(Duration::ZERO));
    }
}
