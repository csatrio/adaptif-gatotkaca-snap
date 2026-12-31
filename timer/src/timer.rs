//! One deadline.

use std::fmt;
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};

use adaptif_gatotkaca_timers::{Timer as WheelTimer, TimerHandle as WheelHandle};

use crate::global::{Global, TimerHandle};
use crate::{Deadline, TimerError, local};

/// Who drives a timer.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum TimerScope {
    /// The thread that polls it, between its other polls: for a timeout of a socket, which that thread serves anyway. It costs no other
    /// thread anything. If the thread computes, or blocks, the thread of the [`GlobalTimer`](crate::GlobalTimer) steps in, and the timer is some
    /// milliseconds late.
    ///
    /// If another thread polls it later, it moves there. On a thread that drives no timers ([`local::enter`]) it is a global one.
    Local,
    /// The [`GlobalTimer`](crate::GlobalTimer) it was made for, a thread of its own, whatever thread polls it. For what has to be in time
    /// whatever the others do.
    Global,
}

/// A deadline: ready once it has passed, and from then on until it is set again or disarmed.
///
/// It serves as a sleep, and as a timeout that is set and disarmed around each of many requests: [`reset`](Self::reset) to a later time
/// and [`disarm`](Self::disarm) leave the timer where it is in the wheel. It is registered by the first poll or `reset`.
///
/// Its output is [`TimerError::Stopped`] if the global wheel was stopped before the time had come. While nothing is set it is pending: poll
/// it again after a `reset`.
#[must_use = "futures do nothing unless polled"]
pub struct Timer {
    /// Of a local timer: where it goes on a thread that drives none.
    global: Option<Arc<Global>>,
    /// The wheel links it where it is, so it is boxed: pinning it in place would need unsafe code.
    timer: Pin<Box<WheelTimer<WheelHandle>>>,
}

impl Timer {
    /// A timer for `deadline`. The first poll puts it into the wheel.
    pub fn new(handle: &TimerHandle, scope: TimerScope, deadline: impl Into<Deadline>) -> Self {
        let global = (scope == TimerScope::Local).then(|| handle.global.clone());
        Self { global, timer: Box::pin(WheelTimer::new(handle.global.wheel.clone(), deadline)) }
    }

    /// Who drives it.
    pub fn scope(&self) -> TimerScope {
        if self.global.is_some() { TimerScope::Local } else { TimerScope::Global }
    }

    /// What it was last set to, also if it is disarmed.
    pub fn deadline(&self) -> Deadline {
        self.timer.deadline()
    }

    /// Sets it to `deadline`, whatever it was before. A task that still waited for it is woken then, or at once if the time has passed.
    pub fn reset(&mut self, deadline: impl Into<Deadline>) {
        self.settle();
        self.timer.as_mut().reset(deadline);
    }

    /// Unsets it: it does not fire, and wakes nobody, until it is set again. That it has fired is forgotten.
    pub fn disarm(&mut self) {
        self.timer.as_mut().disarm();
    }

    /// Whether it is set. It stays so after it has fired.
    pub fn is_armed(&self) -> bool {
        self.timer.is_armed()
    }

    /// Whether it has fired: the wheel came to its deadline. Takes no lock.
    pub fn is_elapsed(&self) -> bool {
        self.timer.is_elapsed()
    }

    /// Moves a local timer to the wheel of this thread, if it is in another.
    fn settle(&mut self) {
        if let Some(global) = &self.global
            && let Some(right) = local::other_wheel(self.timer.handle(), global)
        {
            self.timer.as_mut().move_to(right);
        }
    }
}

impl Future for Timer {
    type Output = Result<(), TimerError>;

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        self.settle();
        self.timer.as_mut().poll(cx)
    }
}

impl fmt::Debug for Timer {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let mut debug = f.debug_struct("Timer");
        debug.field("scope", &self.scope()).field("deadline", &self.deadline());
        debug.field("is_armed", &self.is_armed()).field("is_elapsed", &self.is_elapsed()).finish_non_exhaustive()
    }
}
