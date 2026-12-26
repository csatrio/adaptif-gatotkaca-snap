//! How a thread that is no worker waits.
//!
//! Such a thread owns no reactor: what it registers is in the workers' reactors, whose threads wake it. So it only parks. The one
//! exception is a runtime without workers, whose one reactor is polled by the thread that drives the runtime, while it waits
//! ([`Parker::park_polling`]): nobody else would.

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::task::{Wake, Waker};
use std::thread::{self, Thread};
use std::time::Instant;

use crate::reactors::Reactors;

/// Lets the thread that made it wait until its waker is woken.
#[derive(Debug)]
pub struct Parker {
    state: Arc<State>,
    waker: Waker,
    /// It parks the thread that made it.
    _thread: std::marker::PhantomData<*const ()>,
}

#[derive(Debug)]
struct State {
    thread: Thread,
    reactors: Arc<Reactors>,
    /// Woken, and not yet seen. The park token of the thread alone is not enough: std's own locks may use it up.
    woken: AtomicBool,
    /// The thread sleeps in the poller of the first reactor, so unparking it does nothing: that reactor has to be woken.
    polls: AtomicBool,
}

impl State {
    fn take_woken(&self) -> bool {
        self.woken.swap(false, Ordering::SeqCst)
    }
}

impl Wake for State {
    fn wake(self: Arc<Self>) {
        self.wake_by_ref();
    }

    fn wake_by_ref(self: &Arc<Self>) {
        if self.woken.swap(true, Ordering::SeqCst) {
            return;
        }
        // Whichever is read here, the thread looks at `woken` after it changed `polls`.
        if self.polls.load(Ordering::SeqCst) {
            self.reactors.wake(0);
        } else {
            self.thread.unpark();
        }
    }
}

impl Parker {
    /// For the calling thread.
    pub fn new(reactors: &Arc<Reactors>) -> Self {
        let state = Arc::new(State {
            thread: thread::current(),
            reactors: reactors.clone(),
            woken: AtomicBool::new(false),
            polls: AtomicBool::new(false),
        });
        Self { waker: Waker::from(state.clone()), state, _thread: std::marker::PhantomData }
    }

    /// Ends a wait, or keeps the next one from waiting.
    pub fn waker(&self) -> &Waker {
        &self.waker
    }

    /// Handles the events and timers of the first reactor that are there. Does not wait. Only for the thread that drives a runtime
    /// without workers.
    pub fn poll(&self) {
        self.state.reactors.look(0);
    }

    /// Waits, parked, until the waker is woken, at most until `deadline`.
    pub fn park(&self, deadline: Option<Instant>) {
        // The flag is looked at right before each park, after everything else: what ran before may have used up the thread's token.
        while !self.state.take_woken() {
            match deadline {
                None => thread::park(),
                Some(deadline) => {
                    let left = deadline.saturating_duration_since(Instant::now());
                    if left.is_zero() {
                        return;
                    }
                    thread::park_timeout(left);
                }
            }
        }
    }

    /// Waits in the poller of the first reactor until the waker is woken, something there was handled, or `deadline`. If it was woken
    /// already, only [`poll`](Self::poll)s. Only for the thread that drives a runtime without workers: one thread at a time.
    pub fn park_polling(&self, deadline: Option<Instant>) {
        let state = &*self.state;
        if state.take_woken() {
            self.poll();
            return;
        }
        state.polls.store(true, Ordering::SeqCst);
        // Who woke it before that has not woken the reactor.
        if !state.woken.load(Ordering::SeqCst) {
            state.reactors.sleep(0, deadline);
        }
        state.polls.store(false, Ordering::SeqCst);
        state.take_woken();
    }
}
