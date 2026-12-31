//! The handle to a runtime, and the join handle of its tasks.

use std::fmt;
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};

use adaptif_gatotkaca_snap_contracts::task::{JoinError, Spawn, TaskHandle};
use adaptif_gatotkaca_snap_io::Reactor;
use adaptif_gatotkaca_snap_task as task;
use gk_snap_timer::shared::TimerHandle;

use crate::cancellation::CancellationToken;
use crate::context::{self, EnterGuard};
use crate::executor::Executor;

/// A handle to a [`SnapRuntime`](crate::SnapRuntime): spawns work on it from any thread. Cheap to clone.
#[derive(Clone)]
pub struct SnapHandle {
    pub(crate) executor: Arc<Executor>,
}

impl SnapHandle {
    pub(crate) fn of(executor: Arc<Executor>) -> Self {
        Self { executor }
    }

    /// The runtime this thread works for, is blocked on in `block_on`, or has [entered](Self::enter).
    pub fn try_current() -> Option<Self> {
        context::current()
    }

    /// Makes this runtime the [current](Self::try_current) one of the thread until the guard is dropped.
    pub fn enter(&self) -> EnterGuard {
        context::enter(self.clone())
    }

    /// What watches this runtime's sockets and timers: for sockets made with [`Async`](adaptif_gatotkaca_snap_io::Async) directly.
    pub fn reactor(&self) -> &Arc<Reactor> {
        &self.executor.reactor
    }

    /// The wheel of this runtime's timer thread, for timers of other runtimes: whoever has it makes a [`Timer`](crate::timers::shared::Timer) for it, or moves one
    /// there, and waits for that on any thread. It is ready with an error once this runtime has shut down.
    ///
    /// Only make timers for it. Its `poll_timers` is for this runtime's thread: whoever else calls it takes that one's place, and the thread no longer hears of earlier timers.
    pub fn timer_wheel(&self) -> &TimerHandle {
        self.executor.timer.handle()
    }

    /// A number of its own for each runtime of the process.
    pub fn runtime_id(&self) -> u64 {
        self.executor.runtime
    }

    /// Tasks and blocking calls that have not ended. One whose join handle just resolved may be counted a moment longer; the other way
    /// round never happens, so after a clean shutdown every task is finished.
    pub fn live_tasks(&self) -> usize {
        self.executor.live_tasks()
    }

    /// Spawns a task. The interface's `GatotkacaRuntimeHandle` has the rules for this and the methods below.
    pub fn spawn<F>(&self, future: F) -> JoinHandle<F::Output>
    where
        F: Future + Send + 'static,
        F::Output: Send + 'static,
    {
        JoinHandle(self.executor.spawn(future))
    }

    /// Runs `work`, which may block, on the blocking pool.
    pub fn spawn_blocking<F, T>(&self, work: F) -> JoinHandle<T>
    where
        F: FnOnce() -> T + Send + 'static,
        T: Send + 'static,
    {
        JoinHandle(self.executor.spawn_blocking(work, false))
    }

    /// As [`spawn_blocking`](Self::spawn_blocking), for work that runs even if the runtime is shut down while it is queued.
    pub fn spawn_blocking_mandatory<F, T>(&self, work: F) -> JoinHandle<T>
    where
        F: FnOnce() -> T + Send + 'static,
        T: Send + 'static,
    {
        JoinHandle(self.executor.spawn_blocking(work, true))
    }

    /// Spawns the future that `make` builds, on the thread of the next worker index in turn. The future need not be `Send`.
    pub fn spawn_local<M, F>(&self, make: M) -> JoinHandle<F::Output>
    where
        M: FnOnce() -> F + Send + 'static,
        F: Future + 'static,
        F::Output: Send + 'static,
    {
        self.spawn_local_on(self.executor.next_pinned(), make)
    }

    /// As [`spawn_local`](Self::spawn_local), on the thread of worker `index`.
    ///
    /// # Panics
    ///
    /// Panics if there is no such worker.
    pub fn spawn_local_on<M, F>(&self, index: usize, make: M) -> JoinHandle<F::Output>
    where
        M: FnOnce() -> F + Send + 'static,
        F: Future + 'static,
        F::Output: Send + 'static,
    {
        JoinHandle(self.executor.spawn_pinned(index, make))
    }

    /// How many workers there are.
    pub fn worker_count(&self) -> usize {
        self.executor.workers()
    }

    /// Blocks the calling thread until `future` completes.
    ///
    /// # Panics
    ///
    /// Panics on a worker of a runtime, which it would block, except inside `block_in_place`.
    pub fn block_on<F: Future>(&self, future: F) -> F::Output {
        crate::block_on::block_on(&self.executor, future)
    }

    /// Whether the calling thread may be blocked: it is no worker of a runtime, or inside `block_in_place`.
    pub fn may_block() -> bool {
        context::worker().is_none_or(|worker| worker.may_block)
    }

    /// The index of the worker this thread is, `None` outside the workers of this runtime.
    pub fn current_worker(&self) -> Option<usize> {
        context::worker().filter(|worker| worker.runtime == self.runtime_id()).map(|worker| worker.index)
    }

    /// Whether this thread is the one in `block_on` that runs the tasks of a [current-thread](Self::is_current_thread) runtime.
    pub fn is_driven_here(&self) -> bool {
        self.executor.is_driver()
    }

    /// Runs `work`, which may block, on this thread. A thread that runs tasks lets another one take its place first, if it can.
    pub fn block_in_place<R>(&self, work: impl FnOnce() -> R) -> R {
        self.executor.block_in_place(work)
    }

    /// A token that is cancelled when the shutdown begins.
    pub fn shutdown_token(&self) -> CancellationToken {
        self.executor.shutdown.child_token()
    }

    /// Whether the shutdown has begun.
    pub fn is_shutdown(&self) -> bool {
        self.executor.is_closed()
    }

    /// Spawns a future that is not `Send`, on a runtime of the calling thread ([`current_thread`](crate::SnapRuntime::current_thread)). It runs while this same thread is in `block_on`.
    ///
    /// # Panics
    ///
    /// Panics if the runtime runs its tasks on a pool: those are for `spawn_local`.
    pub fn spawn_here<F>(&self, future: F) -> JoinHandle<F::Output>
    where
        F: Future + 'static,
        F::Output: 'static,
    {
        assert!(self.is_current_thread(), "`spawn_here` needs a current-thread runtime");
        JoinHandle(self.executor.spawn_here(future))
    }

    /// Whether the tasks run on the thread that is in `block_on`.
    pub fn is_current_thread(&self) -> bool {
        self.executor.flavor == crate::executor::Flavor::CurrentThread
    }
}

impl fmt::Debug for SnapHandle {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("SnapHandle").field("runtime", &self.runtime_id()).field("live_tasks", &self.live_tasks()).finish()
    }
}

/// Awaits a spawned task. Dropping it lets the task run on.
pub struct JoinHandle<T>(pub(crate) task::JoinHandle<T>);

impl<T> JoinHandle<T> {
    /// A handle that can only cancel the task.
    pub fn abort_handle(&self) -> task::AbortHandle {
        self.0.abort_handle()
    }

    /// The number of the task, its own within the process.
    pub fn id(&self) -> u64 {
        self.0.id()
    }
}

impl<T> Future for JoinHandle<T> {
    type Output = Result<T, JoinError>;

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        Pin::new(&mut self.0).poll(cx)
    }
}

impl<T> TaskHandle for JoinHandle<T> {
    fn abort(&self) {
        self.0.abort();
    }

    fn is_finished(&self) -> bool {
        self.0.is_finished()
    }
}

/// The contract of snap's own crates for an executor of `Send` futures.
impl Spawn for SnapHandle {
    type JoinHandle<T: Send + 'static> = JoinHandle<T>;

    fn spawn<F>(&self, future: F) -> JoinHandle<F::Output>
    where
        F: Future + Send + 'static,
        F::Output: Send + 'static,
    {
        // The inherent method: a path to a type finds it before a trait's.
        SnapHandle::spawn(self, future)
    }
}

impl<T> fmt::Debug for JoinHandle<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.0.fmt(f)
    }
}
