//! Who drives the timers of Gatotkaca Snap. The timers themselves, a hierarchical timing wheel, are those of `adaptif-gatotkaca-timers` ([`shared`]), which has no
//! thread and no clock: this module brings both. It was the crate `gatotkaca-snap-timer` until 0.4.0, and knows nothing of the reactor.
//!
//! It has no unsafe code, and may get none: the crate around it allows that, this module does not.
//!
//! No timer, handle, deadline or error is a type of our own: each timer is a [`Timer`](shared::Timer) with a [`TimerHandle`](shared::TimerHandle), so that it can
//! be in the wheel of any runtime that uses that crate, and one of theirs in ours. What drives it is a matter of the wheel it is in, which [`TimerScope`] has a name for:
//!
//! - **global**: the wheel of a [`TimerThread`], which does nothing else. A [`GlobalTimer`] names it, and makes them.
//! - **local**: a wheel of the thread that polls it, driven by that thread's own polls ([`local`]). [`GlobalTimer::settle`] puts it there.
//!
//! The resolution is one millisecond. A timer is never early. It is late by what is left of its millisecond, by the up to one more that mio
//! rounds a wait up to on Linux and Windows, and by the time until whoever drives it gets to run.

#![forbid(unsafe_code)]

mod global;
pub mod local;
mod watch;

pub use adaptif_gatotkaca_timers as shared;
pub use global::{GlobalTimer, TimerThread};

/// Who drives a timer. The choice of whoever has it: a local one is given to [`GlobalTimer::settle`] before each poll and each reset, a global one is left where it is.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum TimerScope {
    /// The thread that polls it, between its other polls: for a timeout of a socket, which that thread serves anyway. It costs no other
    /// thread anything. If the thread computes, or blocks, the runtime's timer thread steps in, and the timer is some milliseconds late.
    ///
    /// If another thread polls it later, it moves there. On a thread that drives no timers ([`local::enter`]), which is one that is neither of a runtime nor in `block_on`, it is
    /// a global one.
    Local,
    /// The runtime's timer thread, whatever thread polls it. For what has to be in time whatever the others do.
    Global,
}
