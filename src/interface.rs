//! The traits of `adaptif-gatotkaca-runtime` on the types of this crate.

use std::fmt;
use std::future::{Future, poll_fn};
use std::io;
use std::pin::Pin;
use std::time::Duration;

use adaptif_gatotkaca_runtime::cancellation::GatotkacaCancellationToken;
use adaptif_gatotkaca_runtime::runtime::{GatotkacaJoinHandle, GatotkacaRuntimeHandle, OwnedRuntime, ShutdownResult};
use adaptif_gatotkaca_runtime::signals::{GatotkacaSignalListener, GatotkacaSignals, Signal};
use adaptif_gatotkaca_snap_contracts::config::RuntimeConfig;
use adaptif_gatotkaca_snap_contracts::error::SnapError;
use adaptif_gatotkaca_snap_contracts::task::{JoinError, TaskHandle};
use adaptif_gatotkaca_snap_io::{Readiness, SignalListener};
use adaptif_gatotkaca_threadpool_interface::BlockingExecutor;

use crate::budget::{self, Unconstrained, YieldNow};
use crate::cancellation::{CancellationToken, Cancelled};
use crate::handle::{JoinHandle, SnapHandle};
use crate::runtime::SnapRuntime;

impl OwnedRuntime for SnapRuntime {
    type Handle = SnapHandle;

    /// # Panics
    ///
    /// Panics if the system refuses the threads; [`SnapRuntime::new`] gives the error instead.
    fn create() -> Self {
        Self::new(&RuntimeConfig::default()).unwrap_or_else(|error| panic!("the runtime cannot start: {error}"))
    }

    fn block_on<F: Future>(&self, future: F) -> F::Output {
        Self::block_on(self, future)
    }

    fn handle(&self) -> SnapHandle {
        Self::handle(self)
    }

    fn shutdown(&self, timeout: Option<Duration>) -> ShutdownResult {
        Self::shutdown(self, timeout)
    }
}

impl GatotkacaRuntimeHandle for SnapHandle {
    type JoinError = JoinError;
    type JoinHandle<T: Send + 'static> = JoinHandle<T>;
    type Timer = Self;
    type Signals = Signals;
    type CancellationToken = CancellationToken;
    type Readiness = Readiness;
    type Unconstrained<F: Future> = Unconstrained<F>;
    type BlockingPool = BlockingPool;

    fn spawn<F>(&self, future: F) -> JoinHandle<F::Output>
    where
        F: Future + Send + 'static,
        F::Output: Send + 'static,
    {
        Self::spawn(self, future)
    }

    fn spawn_blocking<F, T>(&self, work: F) -> JoinHandle<T>
    where
        F: FnOnce() -> T + Send + 'static,
        T: Send + 'static,
    {
        Self::spawn_blocking(self, work)
    }

    fn blocking_pool(&self) -> BlockingPool {
        BlockingPool(self.clone())
    }

    fn spawn_local<M, Fut>(&self, make: M) -> JoinHandle<Fut::Output>
    where
        M: FnOnce() -> Fut + Send + 'static,
        Fut: Future + 'static,
        Fut::Output: Send + 'static,
    {
        Self::spawn_local(self, make)
    }

    fn worker_count(&self) -> usize {
        Self::worker_count(self)
    }

    fn current_worker(&self) -> Option<usize> {
        Self::current_worker(self)
    }

    fn spawn_on<F>(&self, i: usize, future: F) -> JoinHandle<F::Output>
    where
        F: Future + Send + 'static,
        F::Output: Send + 'static,
    {
        // A hint, which snap does not follow: a task runs where it is woken, or where it is stolen to
        // (docs/ARCHITECTURE.md, "The way of a task"). Only the index is checked.
        self.executor.check_worker(i);
        Self::spawn(self, future)
    }

    fn spawn_local_on<M, Fut>(&self, i: usize, make: M) -> JoinHandle<Fut::Output>
    where
        M: FnOnce() -> Fut + Send + 'static,
        Fut: Future + 'static,
        Fut::Output: Send + 'static,
    {
        Self::spawn_local_on(self, i, make)
    }

    fn yield_now(&self) -> impl Future<Output = ()> + Send + 'static {
        YieldNow::default()
    }

    fn consume_budget(&self) -> impl Future<Output = ()> + Send + 'static {
        poll_fn(budget::poll_proceed)
    }

    fn has_budget_remaining(&self) -> bool {
        budget::has_remaining()
    }

    fn unconstrained<F: Future>(&self, future: F) -> Unconstrained<F> {
        Unconstrained::new(future)
    }

    fn block_in_place<F, T>(&self, work: F) -> T
    where
        F: FnOnce() -> T,
    {
        Self::block_in_place(self, work)
    }

    fn timer(&self) -> Self {
        self.clone()
    }

    fn signals(&self) -> Signals {
        Signals(self.clone())
    }

    fn readiness(&self) -> Readiness {
        Readiness::new(self.executor.reactor.clone())
    }

    fn shutdown_token(&self) -> CancellationToken {
        Self::shutdown_token(self)
    }
}

impl<T: Send + 'static> GatotkacaJoinHandle for JoinHandle<T> {
    fn abort(&self) {
        TaskHandle::abort(self);
    }

    fn is_finished(&self) -> bool {
        TaskHandle::is_finished(self)
    }
}

/// The blocking pool of a runtime, as the thread pool's interface.
#[derive(Debug, Clone)]
pub struct BlockingPool(SnapHandle);

impl BlockingExecutor for BlockingPool {
    type Error = JoinError;
    type Handle<R: Send + 'static> = JoinHandle<R>;

    fn spawn<F, R>(&self, work: F) -> JoinHandle<R>
    where
        F: FnOnce() -> R + Send + 'static,
        R: Send + 'static,
    {
        self.0.spawn_blocking(work)
    }

    fn spawn_mandatory<F, R>(&self, work: F) -> JoinHandle<R>
    where
        F: FnOnce() -> R + Send + 'static,
        R: Send + 'static,
    {
        self.0.spawn_blocking_mandatory(work)
    }

    fn is_my_pool(&self) -> bool {
        false
    }

    fn is_shutdown(&self) -> bool {
        self.0.is_shutdown()
    }
}

impl GatotkacaCancellationToken for CancellationToken {
    type Cancelled = Cancelled;

    fn new() -> Self {
        Self::new()
    }

    fn cancel(&self) {
        Self::cancel(self);
    }

    fn is_cancelled(&self) -> bool {
        Self::is_cancelled(self)
    }

    fn cancelled(&self) -> Cancelled {
        Self::cancelled(self)
    }

    fn child_token(&self) -> Self {
        Self::child_token(self)
    }
}

/// The signals of the process, as one runtime hears them.
#[derive(Debug, Clone)]
pub struct Signals(SnapHandle);

impl GatotkacaSignals for Signals {
    type Listener = Listener;

    fn listen(&self, signal: Signal) -> io::Result<Listener> {
        SignalListener::new(&self.0.executor.reactor, signal).map(Listener)
    }

    fn ctrl_c(&self) -> impl Future<Output = io::Result<()>> + Send + 'static {
        // Listens from now on, not from the first poll.
        let listener = self.listen(Signal::Interrupt);
        async move {
            match listener?.recv().await {
                Some(()) => Ok(()),
                None => Err(SnapError::ShutDown.into()),
            }
        }
    }
}

/// Hears one signal. From [`GatotkacaSignals::listen`].
pub struct Listener(SignalListener);

impl GatotkacaSignalListener for Listener {
    async fn recv(&mut self) -> Option<()> {
        poll_fn(|cx| Pin::new(&mut self.0).poll_recv(cx)).await.then_some(())
    }
}

impl fmt::Debug for Listener {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("Listener { .. }")
    }
}
