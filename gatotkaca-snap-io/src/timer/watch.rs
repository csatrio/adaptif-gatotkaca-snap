//! What a thread does for the wheels of others: the timers of a thread that computes, or blocks inside of a poll, fire all the same.
//!
//! It is "Helping a late driver" of the readme of `adaptif-gatotkaca-timers`. A [`TimerThread`](crate::timer::TimerThread) knows the local wheels that have timers of its runtime. As long as their threads drive them it does nothing. When
//! one is late by [`GRACE`], it steps in.
//!
//! It has to hear of a new first timer, but only of one that it would sleep past, so that a timeout that never fires costs no system call. The thread
//! says until when it waits, and then looks at the wheels once more; whoever sets a timer has it in the wheel, and then reads until when the thread
//! waits. One of the two sees the other: the wheel's `next_wake` is `SeqCst` for this.
//!
//! There is no lock but those of the wheels: the list of them is the thread's own, and others send it theirs.

use std::sync::atomic::{AtomicU64, Ordering::SeqCst, fence};
use std::sync::mpsc::{Receiver, Sender, channel};
use std::sync::{Arc, Weak};
use std::task::Waker;
use std::time::{Duration, Instant};

use adaptif_gatotkaca_timers::contracts::{Deadline, TimerDrive};
use adaptif_gatotkaca_timers::{TimerHandle, TimerWheel};

/// How late a timer is before another thread fires it. A thread that waits for its first timer is up to 2 ms late by itself.
const GRACE: Duration = Duration::from_millis(2);

/// What other threads know of the one of a `TimerThread`. Each timer of the runtime counts as an owner, so all is behind one pointer.
#[derive(Debug)]
pub(crate) struct Watch {
    /// The wheel of the thread itself.
    global: TimerHandle,
    /// Ends the wait of the thread.
    thread: Waker,
    /// To its [`Helper`].
    wheels: Sender<Weak<TimerWheel>>,
    start: Instant,
    /// The first timer that the thread knows of, in nanoseconds since `start`: it sleeps past none that is due later. 0 before its first wait.
    knows: AtomicU64,
}

/// What the thread itself has.
pub(crate) struct Helper {
    watch: Arc<Watch>,
    /// Those that were added since it last looked.
    added: Receiver<Weak<TimerWheel>>,
    wheels: Vec<Weak<TimerWheel>>,
}

impl Watch {
    pub(crate) fn new(global: TimerHandle, thread: Waker) -> (Arc<Self>, Helper) {
        let (wheels, added) = channel();
        let watch = Arc::new(Self { global, thread, wheels, start: Instant::now(), knows: AtomicU64::new(0) });
        (watch.clone(), Helper { watch, added, wheels: Vec::new() })
    }

    /// The wheel of the thread itself.
    pub(crate) fn global(&self) -> &TimerHandle {
        &self.global
    }

    /// Ends the wait of the thread.
    pub(crate) fn thread(&self) -> &Waker {
        &self.thread
    }

    /// Looks after `wheel` until that is gone.
    pub(crate) fn add(&self, wheel: &Arc<TimerWheel>) {
        // It fails if the thread has ended: then nobody steps in any more.
        let _ = self.wheels.send(Arc::downgrade(wheel));
        // With the one in `Helper::until`: either the thread finds the wheel, or a `look_by` from here on finds what the thread knows.
        fence(SeqCst);
    }

    /// The first timer of a wheel that is looked after is due at `next`.
    pub(crate) fn look_by(&self, next: Instant) {
        if self.nanos(next.into()) < self.knows.load(SeqCst) {
            self.thread.wake_by_ref();
        }
    }

    /// They reach for 584 years. `u64::MAX` is never.
    fn nanos(&self, time: Deadline) -> u64 {
        match time {
            Deadline::At(time) => u64::try_from(time.saturating_duration_since(self.start).as_nanos()).unwrap_or(u64::MAX),
            Deadline::Never => u64::MAX,
        }
    }
}

impl Helper {
    /// Until when the thread may wait. It has to do so right after, or to ask again.
    pub(crate) fn until(&mut self) -> Option<Instant> {
        loop {
            let first = self.first();
            self.watch.knows.store(self.watch.nanos(first), SeqCst);
            fence(SeqCst);
            if self.first() >= first {
                return match first {
                    Deadline::At(first) => first.checked_add(GRACE),
                    Deadline::Never => None,
                };
            }
        }
    }

    /// Fires what other threads should have fired by `now`.
    pub(crate) fn step_in(&self, now: Instant) {
        for wheel in self.wheels.iter().filter_map(Weak::upgrade) {
            if wheel.next_wake().is_some_and(|next| now.saturating_duration_since(next) >= GRACE) {
                // An error says that wakers panicked, of which the panic hook has told; all others were woken.
                let _ = wheel.fire_due(now);
            }
        }
    }

    /// The first timer of the others. Forgets those that are gone.
    fn first(&mut self) -> Deadline {
        self.wheels.extend(self.added.try_iter());
        self.wheels.retain(|wheel| wheel.strong_count() > 0);
        let timers = self.wheels.iter().filter_map(Weak::upgrade).map(|wheel| wheel.next_wake().into());
        timers.min().unwrap_or(Deadline::Never)
    }
}
