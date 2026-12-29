//! One deadline.

use std::fmt;
use std::future::Future;
use std::pin::Pin;
use std::ptr::NonNull;
use std::sync::Arc;
use std::task::{Context, Poll};
use std::time::Instant;

use crate::Stopped;
use crate::driver::{After, Shared, TimerWheel};
use crate::entry::Entry;

/// A deadline on a [`TimerWheel`]: ready once it has passed, and from then on until it is set again or disarmed.
///
/// It serves as a sleep, and as a timeout that is set and disarmed around each of many requests: [`reset`](Self::reset) to a later time
/// and [`disarm`](Self::disarm) leave the timer where it is in the wheel. It is registered by the first poll or `reset`, and has to be
/// pinned for both.
///
/// Its output is [`Stopped`] if the wheel was stopped before the time had come. While nothing is set it is pending and keeps no waker: poll
/// it again after a `reset`.
#[must_use = "futures do nothing unless polled"]
pub struct Timer {
    shared: Arc<Shared>,
    entry: Entry,
}

impl Timer {
    /// A timer for `deadline`. The first poll puts it into the wheel.
    pub fn new(wheel: &TimerWheel, deadline: Instant) -> Self {
        let entry = Entry::new(wheel.shared.tick_for(deadline));
        Self { shared: wheel.shared.clone(), entry }
    }

    /// A timer with nothing set.
    pub fn disarmed(wheel: &TimerWheel) -> Self {
        Self { shared: wheel.shared.clone(), entry: Entry::idle() }
    }

    /// Sets it to `deadline`, whatever it was before. The task that polled it last is woken then, or at once if the time has passed.
    pub fn reset(self: Pin<&mut Self>, deadline: Instant) {
        let tick = self.shared.tick_for(deadline);
        let after = {
            let mut locked = self.shared.lock();
            if self.entry.move_expiration(tick) {
                return;
            }
            // SAFETY: the lock is that of the only wheel it is ever in. It is pinned, and `drop` takes it out.
            unsafe { self.shared.register(&mut locked.wheel, tick, &self.entry) }
        };
        self.shared.finish(after);
    }

    /// Unsets it: it does not fire, and wakes nobody, until it is set again. That it has fired is forgotten.
    pub fn disarm(self: Pin<&mut Self>) {
        let _locked = self.shared.lock();
        self.entry.disarm();
    }

    /// Whether it is set. It stays so after it has fired.
    pub fn is_armed(&self) -> bool {
        self.entry.is_armed()
    }

    /// Whether it has fired: the wheel came to its deadline. Takes no lock.
    pub fn is_elapsed(&self) -> bool {
        self.entry.is_fired()
    }
}

impl Future for Timer {
    type Output = Result<(), Stopped>;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let mut after = After::default();
        let (polled, replaced) = {
            let mut locked = self.shared.lock();
            if locked.stopped && self.entry.is_armed() && !self.entry.is_fired() {
                // Nothing would ever wake the task.
                return Poll::Ready(Err(Stopped));
            }
            if let Some(tick) = self.entry.unregistered_tick() {
                // SAFETY: as in `reset`.
                after = unsafe { self.shared.register(&mut locked.wheel, tick, &self.entry) };
            }
            // SAFETY: the lock is held.
            unsafe { self.entry.poll(cx.waker()) }
        };
        drop(replaced);
        self.shared.finish(after);
        polled.map(Ok)
    }
}

impl Drop for Timer {
    fn drop(&mut self) {
        // Under the lock even to look: the wheel may be firing it at this moment. Its waker goes afterwards, with the field.
        let mut locked = self.shared.lock();
        if self.entry.is_registered() {
            // SAFETY: registered, and only ever with this wheel.
            unsafe { locked.wheel.remove(NonNull::from(&self.entry)) };
        }
    }
}

impl fmt::Debug for Timer {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Timer").field("is_armed", &self.is_armed()).field("is_elapsed", &self.is_elapsed()).finish_non_exhaustive()
    }
}
