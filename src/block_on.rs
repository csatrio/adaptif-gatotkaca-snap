//! Drives one future on the calling thread. It waits parked: the workers' reactors hold what it waits for. On a runtime without workers it
//! polls the one reactor while it waits, if it is the thread that runs the queue.

use std::future::Future;
use std::pin::pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::task::{Context, Poll, Wake, Waker};

use adaptif_gatotkaca_snap_io::Parker;

use crate::budget;
use crate::context;
use crate::executor::Executor;
use crate::handle::SnapHandle;

/// Wakes the thread, and says that it was the future that was woken: others wake the thread too.
struct Woken {
    thread: Waker,
    woken: AtomicBool,
}

impl Wake for Woken {
    fn wake(self: Arc<Self>) {
        self.wake_by_ref();
    }

    fn wake_by_ref(self: &Arc<Self>) {
        if !self.woken.swap(true, Ordering::AcqRel) {
            self.thread.wake_by_ref();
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
    let parker = Parker::new(&executor.reactors);
    let woken = Arc::new(Woken { thread: parker.waker().clone(), woken: AtomicBool::new(true) });
    let waker = Waker::from(woken.clone());
    let mut cx = Context::from_waker(&waker);
    let mut driver = executor.drive(&parker);
    loop {
        if woken.woken.swap(false, Ordering::AcqRel)
            && let Poll::Ready(output) = budget::with_full(|| future.as_mut().poll(&mut cx))
        {
            return output;
        }
        if driver.as_ref().is_some_and(|driver| driver.run_some()) {
            parker.poll();
            continue;
        }
        if driver.is_some() {
            // Returns at once, after a look for events, if something was woken since the last time.
            parker.park_polling(None);
        } else {
            parker.park(None);
        }
        if driver.is_none() {
            driver = executor.drive(&parker);
        }
    }
}
