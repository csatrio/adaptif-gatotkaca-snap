//! What a thread does for the wheels of others: the timers of a thread that computes, or blocks inside of a poll, fire all the same.
//!
//! It is "Helping a late driver" of the readme of `adaptif-gatotkaca-timers`. A [`TimerThread`](crate::TimerThread) knows the local wheels that have timers of its runtime. As long as their threads drive them it does nothing. When
//! one is late by [`GRACE`], it steps in.
//!
//! It has to hear of a new first timer, but only of one that it would sleep past, so that a timeout that never fires costs no system call. The thread
//! says until when it waits, and then looks at the wheels once more; whoever sets a timer has it in the wheel, and then reads until when the thread
//! waits. One of the two sees the other: the wheel's `next_wake` is `SeqCst` for this.
//!
//! There is no lock but those of the wheels: the list of them is the thread's own, and others send it theirs.

use std::fmt;
use std::sync::atomic::{AtomicU64, Ordering::SeqCst, fence};
use std::sync::mpsc::{Receiver, Sender, channel};
use std::sync::{Arc, Weak};
use std::task::Waker;
use std::time::{Duration, Instant};

use adaptif_gatotkaca_timers::TimerWheel;
use adaptif_gatotkaca_timers::contracts::TimerDrive;

/// How late a timer is before another thread fires it. A thread that waits for its first timer is up to 2 ms late by itself.
const GRACE: Duration = Duration::from_millis(2);
/// There is no timer to look after.
const NEVER: u64 = u64::MAX;

/// What other threads know of the one of a `TimerThread`. Times are in nanoseconds since `start`, which reach for 584 years.
pub(crate) struct Watch {
    start: Instant,
    /// Ends the wait of the thread.
    thread: Waker,
    /// To its [`Helper`].
    wheels: Sender<Weak<TimerWheel>>,
    /// Until when the thread waits at most. 0 before its first wait.
    waits_until: AtomicU64,
}

/// What the thread itself has.
pub(crate) struct Helper {
    watch: Arc<Watch>,
    /// Those that were added since it last looked.
    added: Receiver<Weak<TimerWheel>>,
    wheels: Vec<Weak<TimerWheel>>,
}

impl Watch {
    pub(crate) fn new(thread: Waker) -> (Arc<Self>, Helper) {
        let (wheels, added) = channel();
        let watch = Arc::new(Self { start: Instant::now(), thread, wheels, waits_until: AtomicU64::new(0) });
        (watch.clone(), Helper { watch, added, wheels: Vec::new() })
    }

    /// Looks after `wheel` until that is gone.
    pub(crate) fn add(&self, wheel: &Arc<TimerWheel>) {
        // It fails if the thread has ended: then nobody steps in any more.
        let _ = self.wheels.send(Arc::downgrade(wheel));
        // With the one in `Helper::until`: either the thread finds the wheel, or a `look_by` from here on finds until when it waits.
        fence(SeqCst);
    }

    /// The first timer of a wheel that is looked after is due at `next`.
    pub(crate) fn look_by(&self, next: Instant) {
        if self.late_at(next) < self.waits_until.load(SeqCst) {
            self.thread.wake_by_ref();
        }
    }

    fn nanos(&self, time: Instant) -> u64 {
        u64::try_from(time.saturating_duration_since(self.start).as_nanos()).unwrap_or(NEVER)
    }

    /// When a timer for `next` is late.
    fn late_at(&self, next: Instant) -> u64 {
        next.checked_add(GRACE).map_or(NEVER, |late| self.nanos(late))
    }
}

impl Helper {
    /// Until when the thread may wait. It has to do so right after, or to ask again.
    pub(crate) fn until(&mut self) -> Option<Instant> {
        loop {
            let first = self.first_late();
            self.watch.waits_until.store(first, SeqCst);
            fence(SeqCst);
            if self.first_late() >= first {
                return if first == NEVER { None } else { self.watch.start.checked_add(Duration::from_nanos(first)) };
            }
        }
    }

    /// Fires what other threads should have fired by `now`.
    pub(crate) fn step_in(&self, now: Instant) {
        let reached = self.watch.nanos(now);
        if reached < self.watch.waits_until.load(SeqCst) {
            return;
        }
        for wheel in self.wheels.iter().filter_map(Weak::upgrade) {
            if wheel.next_wake().is_some_and(|next| self.watch.late_at(next) <= reached) {
                // An error says that wakers panicked, of which the panic hook has told; all others were woken.
                let _ = wheel.fire_due(now);
            }
        }
    }

    /// When the first of the others is late. Forgets those that are gone.
    fn first_late(&mut self) -> u64 {
        self.wheels.extend(self.added.try_iter());
        let mut first = NEVER;
        self.wheels.retain(|wheel| {
            let Some(wheel) = wheel.upgrade() else { return false };
            first = wheel.next_wake().map_or(first, |next| first.min(self.watch.late_at(next)));
            true
        });
        first
    }
}

impl fmt::Debug for Watch {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Watch").finish_non_exhaustive()
    }
}
