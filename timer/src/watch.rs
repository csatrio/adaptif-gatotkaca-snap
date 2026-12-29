//! What a thread does for the wheels of others: the timers of a thread that computes, or blocks inside of a poll, fire all the same.
//!
//! A [`GlobalTimer`](crate::GlobalTimer) knows the local wheels that have timers of its runtime. As long as their threads drive them it does nothing. When
//! one is late by [`GRACE`], it steps in.
//!
//! It has to hear of a new first timer, but only of one that it would sleep past, so that a timeout that never fires costs no system call. The thread
//! says until when it waits, and then looks at the wheels once more; whoever sets a timer writes it down, and then reads until when the thread waits.
//! One of the two sees the other.

use std::sync::atomic::{AtomicU64, Ordering::SeqCst};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError, Weak};
use std::time::{Duration, Instant};

use crate::driver::{Shared, wake_safely};

/// How late a timer is before another thread fires it. A thread that waits for its first timer is up to 2 ms late by itself.
const GRACE: Duration = Duration::from_millis(2);
/// There is no timer to look after.
const NEVER: u64 = u64::MAX;

/// Of the wheel of a `GlobalTimer`.
#[derive(Default)]
pub(crate) struct Watch {
    wheels: Mutex<Vec<Weak<Shared>>>,
    /// The tick, of the wheel that this belongs to, until which its thread waits at most. 0 before its first wait.
    waits_until: AtomicU64,
}

impl Watch {
    /// Looks after `wheel` until that is gone.
    pub(crate) fn add(&self, wheel: &Arc<Shared>) {
        self.lock().push(Arc::downgrade(wheel));
    }

    fn lock(&self) -> MutexGuard<'_, Vec<Weak<Shared>>> {
        // Nothing under it can panic half-way.
        self.wheels.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

/// The calls of a wheel that has a [`Watch`]. On any other they do nothing.
impl Shared {
    /// The first timer of a wheel that is looked after is due at `next`.
    pub(crate) fn look_by(&self, next: Instant) {
        if let Some(watch) = &self.watch
            && self.late_at(next) < watch.waits_until.load(SeqCst)
        {
            self.notify();
        }
    }

    /// Until when the thread may wait. It has to do so right after, or to ask again.
    pub(crate) fn watches_until(&self) -> Option<Instant> {
        let watch = self.watch.as_ref()?;
        loop {
            let first = self.first_late(watch);
            watch.waits_until.store(first, SeqCst);
            if self.first_late(watch) >= first {
                return self.instant_of(first);
            }
        }
    }

    /// Fires what other threads should have fired by `now`.
    pub(crate) fn step_in(&self, now: Instant) {
        let Some(watch) = &self.watch else { return };
        let tick = self.tick_reached(now);
        if tick < watch.waits_until.load(SeqCst) {
            return;
        }
        let is_late = |wheel: &Arc<Shared>| wheel.next_wake().is_some_and(|next| self.late_at(next) <= tick);
        // Collected first: wakers run foreign code.
        let late: Vec<_> = watch.lock().iter().filter_map(Weak::upgrade).filter(is_late).collect();
        for wheel in late {
            wheel.process(now, wake_safely);
        }
    }

    /// The tick of this wheel at which a timer for `next` is late.
    fn late_at(&self, next: Instant) -> u64 {
        next.checked_add(GRACE).map_or(NEVER, |late| self.tick_for(late))
    }

    /// When the first of the others is late. Forgets those that are gone.
    fn first_late(&self, watch: &Watch) -> u64 {
        let mut first = NEVER;
        watch.lock().retain(|wheel| {
            let Some(wheel) = wheel.upgrade() else { return false };
            first = wheel.next_wake().map_or(first, |next| first.min(self.late_at(next)));
            true
        });
        first
    }
}
