//! Drives one future on the calling thread.

use std::future::Future;
use std::pin::pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::task::{Context, Poll, Wake, Waker};
use std::thread::{self, Thread};

use crate::budget;
use crate::context;
use crate::executor::Executor;
use crate::handle::SnapHandle;

/// Unparks the thread, and says that it was the future that was woken: others unpark the thread too.
struct Woken {
    thread: Thread,
    woken: AtomicBool,
}

impl Wake for Woken {
    fn wake(self: Arc<Self>) {
        self.wake_by_ref();
    }

    fn wake_by_ref(self: &Arc<Self>) {
        if !self.woken.swap(true, Ordering::AcqRel) {
            self.thread.unpark();
        }
    }
}

pub(crate) fn block_on<F: Future>(executor: &Arc<Executor>, future: F) -> F::Output {
    assert!(
        context::worker().is_none_or(|worker| worker.may_block),
        "cannot block a worker of the runtime on a future: use `block_in_place` around it, or await it"
    );
    let _current = context::enter(SnapHandle::of(executor.clone()));
    let _worker = context::set_worker(None);
    let mut future = pin!(future);
    let woken = Arc::new(Woken { thread: thread::current(), woken: AtomicBool::new(true) });
    let waker = Waker::from(woken.clone());
    let mut cx = Context::from_waker(&waker);
    let mut driver = executor.drive();
    loop {
        if woken.woken.swap(false, Ordering::AcqRel) {
            let polled = if driver.is_some() { budget::with_full(|| future.as_mut().poll(&mut cx)) } else { future.as_mut().poll(&mut cx) };
            if let Poll::Ready(output) = polled {
                return output;
            }
        }
        if let Some(driver) = &driver {
            driver.run_some();
            // An unpark that comes after this look at the queue makes `park` return at once.
            if driver.has_tasks() {
                continue;
            }
        }
        if !woken.woken.load(Ordering::Acquire) {
            thread::park();
        }
        if driver.is_none() {
            driver = executor.drive();
        }
    }
}
