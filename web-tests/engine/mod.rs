//! The engine of `gatotkaca-web`'s tests on snap's own interface. `just test-web direct` puts this folder in the place of `tokio_engine`
//! in an exported copy, so the tests run unmodified: their servers on `SnapRuntime`, `SnapNet` and `SnapFs`, without the tokio shim
//! between. The shim serves only the tests' own clients, on the same runtime.
//!
//! It offers what `tokio_engine` does: [`shared`], [`becomes_free`], [`Engine`], [`Net`], [`Fs`]. TLS, which snap has not, is in
//! [`net`].

mod net;
mod tests;

use std::future::Future;
use std::io;
use std::sync::OnceLock;
use std::time::{Duration, Instant};

use adaptif_gatotkaca_runtime::runtime::{GatotkacaRuntimeHandle, OwnedRuntime, ShutdownResult};
use adaptif_gatotkaca_runtime::timers::GatotkacaTimer;
use adaptif_gatotkaca_snap::{SnapHandle, SnapRuntime};

pub(crate) use adaptif_gatotkaca_snap::SnapFs as Fs;
pub(crate) use net::Net;

/// The longest a test waits for the engine, as in `tokio_engine`. Only a failure takes it.
const PATIENCE: Duration = Duration::from_secs(40);

/// The engine of the tests that do not shut it down.
pub(crate) fn shared() -> &'static Engine {
    static ENGINE: OnceLock<Engine> = OnceLock::new();
    ENGINE.get_or_init(Engine::create)
}

/// Waits until `bind` gets the port of a server that has ended.
pub(crate) async fn becomes_free<T>(bind: impl Fn() -> io::Result<T>) {
    while let Err(error) = bind() {
        assert_eq!(error.kind(), io::ErrorKind::AddrInUse, "{error}");
        shared().handle().yield_now().await;
    }
}

/// A snap runtime with a pool.
pub(crate) struct Engine(SnapRuntime);

impl OwnedRuntime for Engine {
    type Handle = Handle;

    fn create() -> Self {
        Self(<SnapRuntime as OwnedRuntime>::create())
    }

    /// Bounded, as every wait of a test.
    fn block_on<F: Future>(&self, future: F) -> F::Output {
        let bounded = GatotkacaTimer::timeout(&self.0.handle(), PATIENCE, future);
        self.0.block_on(bounded).expect("what the test waits for on the engine comes in time")
    }

    fn handle(&self) -> Handle {
        Handle(self.0.handle())
    }

    fn shutdown(&self, timeout: Option<Duration>) -> ShutdownResult {
        self.0.shutdown(timeout)
    }
}

/// Snap's handle, and the few questions the tests ask of it by other names.
#[derive(Clone)]
pub(crate) struct Handle(SnapHandle);

impl Handle {
    /// How many tasks are left once `limit` has passed; none as soon as the last has ended.
    pub(crate) async fn tasks_after(&self, limit: Duration) -> usize {
        let end = Instant::now() + limit;
        while self.tasks() > 0 && Instant::now() < end {
            // On the engine of the caller: this one has nothing left to do.
            shared().handle().timer().sleep(Duration::from_millis(2)).await;
        }
        self.tasks()
    }

    /// How many tasks have not ended.
    pub(crate) fn tasks(&self) -> usize {
        self.0.live_tasks()
    }

    /// Which of the runtimes of the process this is, as a task on it is told by the shim.
    pub(crate) fn id(&self) -> tokio::runtime::Id {
        let _current = self.0.enter();
        tokio::runtime::Handle::current().id()
    }
}

/// So that `Fs::new(&handle)` takes it.
impl std::ops::Deref for Handle {
    type Target = SnapHandle;

    fn deref(&self) -> &SnapHandle {
        &self.0
    }
}

/// Every call goes to snap's.
impl GatotkacaRuntimeHandle for Handle {
    type JoinError = <SnapHandle as GatotkacaRuntimeHandle>::JoinError;
    type JoinHandle<T: Send + 'static> = <SnapHandle as GatotkacaRuntimeHandle>::JoinHandle<T>;
    type Timer = <SnapHandle as GatotkacaRuntimeHandle>::Timer;
    type Signals = <SnapHandle as GatotkacaRuntimeHandle>::Signals;
    type CancellationToken = <SnapHandle as GatotkacaRuntimeHandle>::CancellationToken;
    type Readiness = <SnapHandle as GatotkacaRuntimeHandle>::Readiness;
    type Unconstrained<F: Future> = <SnapHandle as GatotkacaRuntimeHandle>::Unconstrained<F>;
    type BlockingPool = <SnapHandle as GatotkacaRuntimeHandle>::BlockingPool;

    fn spawn<F>(&self, future: F) -> Self::JoinHandle<F::Output>
    where
        F: Future + Send + 'static,
        F::Output: Send + 'static,
    {
        self.0.spawn(future)
    }

    fn spawn_blocking<F, T>(&self, work: F) -> Self::JoinHandle<T>
    where
        F: FnOnce() -> T + Send + 'static,
        T: Send + 'static,
    {
        self.0.spawn_blocking(work)
    }

    fn blocking_pool(&self) -> Self::BlockingPool {
        self.0.blocking_pool()
    }

    fn spawn_local<M, Fut>(&self, make: M) -> Self::JoinHandle<Fut::Output>
    where
        M: FnOnce() -> Fut + Send + 'static,
        Fut: Future + 'static,
        Fut::Output: Send + 'static,
    {
        self.0.spawn_local(make)
    }

    fn worker_count(&self) -> usize {
        self.0.worker_count()
    }

    fn current_worker(&self) -> Option<usize> {
        self.0.current_worker()
    }

    fn spawn_on<F>(&self, i: usize, future: F) -> Self::JoinHandle<F::Output>
    where
        F: Future + Send + 'static,
        F::Output: Send + 'static,
    {
        self.0.spawn_on(i, future)
    }

    fn spawn_local_on<M, Fut>(&self, i: usize, make: M) -> Self::JoinHandle<Fut::Output>
    where
        M: FnOnce() -> Fut + Send + 'static,
        Fut: Future + 'static,
        Fut::Output: Send + 'static,
    {
        self.0.spawn_local_on(i, make)
    }

    fn yield_now(&self) -> impl Future<Output = ()> + Send + 'static {
        self.0.yield_now()
    }

    fn consume_budget(&self) -> impl Future<Output = ()> + Send + 'static {
        self.0.consume_budget()
    }

    fn has_budget_remaining(&self) -> bool {
        self.0.has_budget_remaining()
    }

    fn unconstrained<F: Future>(&self, future: F) -> Self::Unconstrained<F> {
        self.0.unconstrained(future)
    }

    fn block_in_place<F, T>(&self, work: F) -> T
    where
        F: FnOnce() -> T,
    {
        self.0.block_in_place(work)
    }

    fn timer(&self) -> Self::Timer {
        self.0.timer()
    }

    fn signals(&self) -> Self::Signals {
        self.0.signals()
    }

    fn readiness(&self) -> Self::Readiness {
        self.0.readiness()
    }

    fn shutdown_token(&self) -> Self::CancellationToken {
        GatotkacaRuntimeHandle::shutdown_token(&self.0)
    }
}
