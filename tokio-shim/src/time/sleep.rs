//! Waits for an instant, on a timer of snap's.

#![forbid(unsafe_code)]

use std::fmt;
use std::panic::Location;
use std::pin::Pin;
use std::task::{Context, Poll};

use adaptif_gatotkaca_runtime::timers::GatotkacaTimer;
use adaptif_gatotkaca_snap::timers::{Sleep as Timer, TimerScope};

use super::{Duration, Instant, far_future};

/// Completes at an instant. From [`sleep`] and [`sleep_until`].
#[must_use = "futures do nothing unless you `.await` or poll them"]
pub struct Sleep {
    timer: Timer,
    deadline: Instant,
}

/// Waits until `deadline`.
///
/// # Panics
///
/// Panics outside a runtime.
#[track_caller]
pub fn sleep_until(deadline: Instant) -> Sleep {
    Sleep { timer: crate::current().sleep_until(deadline.into_std()), deadline }
}

/// Waits for `duration`.
///
/// # Panics
///
/// Panics outside a runtime.
#[track_caller]
pub fn sleep(duration: Duration) -> Sleep {
    sleep_until(Instant::now().checked_add(duration).unwrap_or_else(far_future))
}

impl Sleep {
    /// For [`timeout`](super::timeout()), which mostly bounds an operation of a socket: driven by the thread that polls it.
    #[track_caller]
    pub(super) fn new_timeout(deadline: Instant, _: Option<&'static Location<'static>>) -> Self {
        let Self { timer, deadline } = sleep_until(deadline);
        Self { timer: timer.with_scope(TimerScope::Local), deadline }
    }

    /// When it completes.
    pub fn deadline(&self) -> Instant {
        self.deadline
    }

    /// Whether the time has come.
    pub fn is_elapsed(&self) -> bool {
        self.timer.is_elapsed()
    }

    /// Completes at `deadline` instead, also if it has completed already.
    pub fn reset(mut self: Pin<&mut Self>, deadline: Instant) {
        self.deadline = deadline;
        self.timer.reset(Some(deadline.into_std()));
    }

    /// For [`Interval`](super::Interval), which polls again before it waits: here setting the time costs nothing until then.
    pub(super) fn set_deadline(self: Pin<&mut Self>, deadline: Instant) {
        self.reset(deadline);
    }
}

impl Future for Sleep {
    type Output = ();

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()> {
        Pin::new(&mut self.timer).poll(cx)
    }
}

impl fmt::Debug for Sleep {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Sleep").field("deadline", &self.deadline).finish_non_exhaustive()
    }
}
