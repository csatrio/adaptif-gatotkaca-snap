//! What a thread does for the wheels of others: the timers of a thread that computes, or blocks inside of a poll, fire all the same.
//!
//! A [`GlobalTimer`](super::GlobalTimer) knows the local wheels that have timers of its runtime. As long as their threads drive them it does nothing. When
//! one is late by [`GRACE`], it steps in.
//!
//! It has to hear of a new first timer, but only of one that it would sleep past, so that a timeout that never fires costs no system call. The thread
//! says until when it waits, and then looks at the wheels once more; whoever sets a timer has it in the wheel, and then reads until when the thread
//! waits. One of the two sees the other: the wheel's `next_wake` is `SeqCst` for this.

use std::fmt;
use std::sync::atomic::{AtomicU64, Ordering::SeqCst};
use std::sync::{Arc, Mutex, Weak};
use std::task::Waker;
use std::time::{Duration, Instant};

use adaptif_gatotkaca_timers::TimerWheel;
use adaptif_gatotkaca_timers::contracts::TimerDrive;

use crate::lock;

/// How late a timer is before another thread fires it. A thread that waits for its first timer is up to 2 ms late by itself.
const GRACE: Duration = Duration::from_millis(2);
/// There is no timer to look after.
const NEVER: u64 = u64::MAX;

/// Of the thread of a `GlobalTimer`. Times are in nanoseconds since `start`, which reach for 584 years.
pub(super) struct Watch {
    start: Instant,
    /// Ends the wait of the thread.
    thread: Waker,
    wheels: Mutex<Vec<Weak<TimerWheel>>>,
    /// Until when the thread waits at most. 0 before its first wait.
    waits_until: AtomicU64,
}

impl Watch {
    pub(super) fn new(thread: Waker) -> Self {
        Self { start: Instant::now(), thread, wheels: Mutex::default(), waits_until: AtomicU64::new(0) }
    }

    /// Looks after `wheel` until that is gone.
    pub(super) fn add(&self, wheel: &Arc<TimerWheel>) {
        lock(&self.wheels).push(Arc::downgrade(wheel));
    }

    /// The first timer of a wheel that is looked after is due at `next`.
    pub(super) fn look_by(&self, next: Instant) {
        if self.late_at(next) < self.waits_until.load(SeqCst) {
            self.thread.wake_by_ref();
        }
    }

    /// Until when the thread may wait. It has to do so right after, or to ask again.
    pub(super) fn until(&self) -> Option<Instant> {
        loop {
            let first = self.first_late();
            self.waits_until.store(first, SeqCst);
            if self.first_late() >= first {
                return if first == NEVER { None } else { self.start.checked_add(Duration::from_nanos(first)) };
            }
        }
    }

    /// Fires what other threads should have fired by `now`.
    pub(super) fn step_in(&self, now: Instant) {
        let reached = self.nanos(now);
        if reached < self.waits_until.load(SeqCst) {
            return;
        }
        let is_late = |wheel: &Arc<TimerWheel>| wheel.next_wake().is_some_and(|next| self.late_at(next) <= reached);
        // Collected first: wakers run foreign code.
        let late: Vec<_> = lock(&self.wheels).iter().filter_map(Weak::upgrade).filter(is_late).collect();
        for wheel in late {
            // An error says that wakers panicked, of which the panic hook has told; all others were woken.
            let _ = wheel.fire_due(now);
        }
    }

    fn nanos(&self, time: Instant) -> u64 {
        u64::try_from(time.saturating_duration_since(self.start).as_nanos()).unwrap_or(NEVER)
    }

    /// When a timer for `next` is late.
    fn late_at(&self, next: Instant) -> u64 {
        next.checked_add(GRACE).map_or(NEVER, |late| self.nanos(late))
    }

    /// When the first of the others is late. Forgets those that are gone.
    fn first_late(&self) -> u64 {
        let mut first = NEVER;
        lock(&self.wheels).retain(|wheel| {
            let Some(wheel) = wheel.upgrade() else { return false };
            first = wheel.next_wake().map_or(first, |next| first.min(self.late_at(next)));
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
