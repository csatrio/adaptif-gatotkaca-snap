//! The runtime, its budget, its timers and its files.

#![forbid(unsafe_code)]

use std::io;
use std::task::{Context, Poll};
use std::time::Duration;

use adaptif_gatotkaca_snap::{EnterGuard, SnapHandle, SnapRuntime, budget};
use adaptif_gatotkaca_tokio_shim::backend::{CoopImpl, HandleImpl, RuntimeConfig, RuntimeImpl};

use crate::task_impl::{Abort, Join};

/// Snap, as the runtime under tokio's API. It is public because the types of this crate name it; there is no use for it.
#[derive(Clone, Debug)]
pub struct Backend(pub(crate) SnapHandle);

/// The budget is snap's: 128 operations for each poll, as in tokio.
impl CoopImpl for Backend {
    fn poll_proceed(cx: &mut Context<'_>) -> Poll<()> {
        budget::poll_proceed(cx)
    }

    fn give_back() {
        budget::give_back();
    }

    fn has_remaining() -> bool {
        budget::has_remaining()
    }

    fn without(poll: &mut dyn FnMut()) {
        budget::without(poll);
    }

    fn may_block() -> bool {
        // In the `block_on` of a current-thread runtime, too: the task that is waited for may be one that only this thread runs.
        SnapHandle::may_block() && !SnapHandle::try_current().is_some_and(|handle| handle.is_driven_here())
    }
}

/// A runtime of snap's.
#[derive(Debug)]
pub struct Runtime(SnapRuntime);

impl RuntimeImpl for Runtime {
    type Handle = Backend;

    fn build(config: &RuntimeConfig) -> io::Result<Self> {
        let snap = adaptif_gatotkaca_snap::RuntimeConfig {
            worker_threads: config.worker_threads,
            max_blocking_threads: config.max_blocking_threads,
        };
        let build = if config.current_thread { SnapRuntime::current_thread } else { SnapRuntime::new };
        build(&snap).map(Self)
    }

    fn handle(&self) -> Backend {
        Backend(self.0.handle())
    }

    #[track_caller]
    fn block_on<F: Future>(&self, future: F) -> F::Output {
        self.0.block_on(future)
    }

    fn shutdown(self, timeout: Option<Duration>) {
        self.0.stop_and_wait(timeout);
    }
}

impl HandleImpl for Backend {
    type Runtime = Runtime;
    type EnterGuard = EnterGuard;
    type JoinHandle<T> = Join<T>;
    type AbortHandle = Abort;

    fn try_current() -> Option<Self> {
        SnapHandle::try_current().map(Self)
    }

    fn enter(&self) -> EnterGuard {
        self.0.enter()
    }

    fn block_on<F: Future>(&self, future: F) -> F::Output {
        self.0.block_on(future)
    }

    fn spawn<F>(&self, future: F) -> Join<F::Output>
    where
        F: Future + Send + 'static,
        F::Output: Send + 'static,
    {
        Join(self.0.spawn(future))
    }

    fn spawn_here<F>(&self, future: F) -> Join<F::Output>
    where
        F: Future + 'static,
        F::Output: 'static,
    {
        Join(self.0.spawn_here(future))
    }

    fn spawn_blocking<F, R>(&self, work: F) -> Join<R>
    where
        F: FnOnce() -> R + Send + 'static,
        R: Send + 'static,
    {
        Join(self.0.spawn_blocking(work))
    }

    fn spawn_mandatory_blocking(&self, work: impl FnOnce() + Send + 'static) {
        drop(self.0.spawn_blocking_mandatory(work));
    }

    fn block_in_place<R>(&self, work: impl FnOnce() -> R) -> R {
        self.0.block_in_place(work)
    }

    fn is_current_thread(&self) -> bool {
        self.0.is_current_thread()
    }

    fn current_worker(&self) -> Option<usize> {
        self.0.current_worker()
    }

    fn is_driven_here(&self) -> bool {
        self.0.is_driven_here()
    }

    fn runtime_id(&self) -> u64 {
        self.0.runtime_id()
    }

    fn worker_count(&self) -> usize {
        self.0.worker_count()
    }

    fn live_tasks(&self) -> usize {
        self.0.live_tasks()
    }
}

#[cfg(feature = "time")]
mod time {
    use std::pin::Pin;
    use std::task::{Context, Poll};
    use std::time::Instant;

    use adaptif_gatotkaca_runtime::timers::GatotkacaTimer;
    use adaptif_gatotkaca_snap::timers::{Sleep, TimerScope};
    use adaptif_gatotkaca_tokio_shim::backend::{SleepImpl, TimeImpl, TimerUse};

    use super::Backend;

    /// A timer of snap's.
    #[derive(Debug)]
    pub struct Timer(Sleep);

    impl TimeImpl for Backend {
        type Sleep = Timer;

        fn sleep_until(&self, deadline: Instant, use_: TimerUse) -> Timer {
            let timer = self.0.sleep_until(deadline);
            Timer(match use_ {
                TimerUse::Sleep => timer,
                // Driven by the thread that polls it (docs/QA.md, R96).
                TimerUse::Timeout => timer.with_scope(TimerScope::Local),
            })
        }
    }

    impl SleepImpl for Timer {
        fn is_elapsed(&self) -> bool {
            self.0.is_elapsed()
        }

        fn reset(&mut self, deadline: Instant) {
            self.0.reset(Some(deadline));
        }
    }

    impl Future for Timer {
        type Output = ();

        fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()> {
            Pin::new(&mut self.0).poll(cx)
        }
    }
}
