//! One deadline.

use std::fmt;
use std::future::Future;
use std::pin::Pin;
use std::ptr::NonNull;
use std::sync::Arc;
use std::task::{Context, Poll};
use std::time::Instant;

use crate::driver::{After, Shared, TimerHandle};
use crate::entry::Entry;
use crate::{Stopped, local};

/// Who drives a timer.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum TimerScope {
    /// The thread that polls it, between its other polls: for a timeout of a socket, which that thread serves anyway. It costs no other
    /// thread anything. If the thread computes, or blocks, the thread of the [`GlobalTimer`](crate::GlobalTimer) steps in, and the timer is some
    /// milliseconds late. A [`TimerWheel`](crate::TimerWheel) without one does not step in.
    ///
    /// If another thread polls it later, it moves there. On a thread that drives no timers ([`local::enter`]) it is a global one.
    Local,
    /// The wheel it was made for, whatever thread polls it; with a [`GlobalTimer`](crate::GlobalTimer) that is a thread of its own. For what
    /// has to be in time whatever the others do.
    Global,
}

/// A deadline: ready once it has passed, and from then on until it is set again or disarmed.
///
/// It serves as a sleep, and as a timeout that is set and disarmed around each of many requests: [`reset`](Self::reset) to a later time
/// and [`disarm`](Self::disarm) leave the timer where it is in the wheel. It is registered by the first poll or `reset`, and has to be
/// pinned for both.
///
/// Its output is [`Stopped`] if the global wheel was stopped before the time had come. While nothing is set it is pending and keeps no
/// waker: poll it again after a `reset`.
#[must_use = "futures do nothing unless polled"]
pub struct Timer {
    /// The wheel it is in, or was last.
    shared: Arc<Shared>,
    /// Of a local timer: where it goes on a thread that drives none.
    global: Option<Arc<Shared>>,
    deadline: Instant,
    entry: Entry,
}

impl Timer {
    /// A timer for `deadline`. The first poll puts it into the wheel.
    pub fn new(handle: &TimerHandle, scope: TimerScope, deadline: Instant) -> Self {
        let global = (scope == TimerScope::Local).then(|| handle.shared.clone());
        Self { shared: handle.shared.clone(), global, deadline, entry: Entry::new() }
    }

    /// Who drives it.
    pub fn scope(&self) -> TimerScope {
        if self.global.is_some() { TimerScope::Local } else { TimerScope::Global }
    }

    /// What it was last set to, also if it is disarmed.
    pub fn deadline(&self) -> Instant {
        self.deadline
    }

    /// Sets it to `deadline`, whatever it was before. The task that polled it last is woken then, or at once if the time has passed.
    pub fn reset(mut self: Pin<&mut Self>, deadline: Instant) {
        self.as_mut().settle();
        // SAFETY: nothing is moved out, and `entry` is not touched.
        unsafe { self.as_mut().get_unchecked_mut() }.deadline = deadline;
        let tick = self.shared.tick_for(deadline);
        let after = {
            let mut locked = self.shared.lock();
            if self.entry.move_expiration(tick) {
                return;
            }
            // SAFETY: the lock is that of the wheel it is in, if it is in one. It is pinned, and `drop` takes it out.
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

    /// Takes a local timer out of its wheel if that is not the one of this thread. If it is set the next poll or `reset` registers it.
    fn settle(self: Pin<&mut Self>) {
        let Some(global) = &self.global else { return };
        let Some(right) = local::other_wheel(&self.shared, global) else { return };
        {
            let mut locked = self.shared.lock();
            if self.entry.is_registered() {
                // SAFETY: registered, and `shared` is the wheel it is in.
                unsafe { locked.wheel.remove(NonNull::from(&self.entry)) };
            }
            self.entry.leave();
        }
        // SAFETY: nothing is moved out, and `entry` is not touched.
        unsafe { self.get_unchecked_mut() }.shared = right;
    }
}

impl Future for Timer {
    type Output = Result<(), Stopped>;

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        self.as_mut().settle();
        let mut after = After::default();
        let (polled, replaced) = {
            let mut locked = self.shared.lock();
            if locked.stopped && self.entry.is_armed() && !self.entry.is_fired() {
                // Nothing would ever wake the task.
                return Poll::Ready(Err(Stopped));
            }
            if self.entry.is_new() {
                let tick = self.shared.tick_for(self.deadline);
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
            // SAFETY: registered, and `shared` is the wheel it is in.
            unsafe { locked.wheel.remove(NonNull::from(&self.entry)) };
        }
    }
}

impl fmt::Debug for Timer {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let mut debug = f.debug_struct("Timer");
        debug.field("scope", &self.scope()).field("deadline", &self.deadline);
        debug.field("is_armed", &self.is_armed()).field("is_elapsed", &self.is_elapsed()).finish_non_exhaustive()
    }
}
