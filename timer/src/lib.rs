//! Who drives the timers of Gatotkaca Snap. The timers themselves, a hierarchical timing wheel, are those of `adaptif-gatotkaca-timers`, which
//! has no thread and no clock: this crate brings both.
//!
//! A [`Timer`] is one deadline: a future that can be set again, and disarmed, as often as one likes. Its [`TimerScope`] says who drives it:
//!
//! - **local**: a wheel of the thread that polls it, driven by that thread's own polls ([`local`]). For timeouts of sockets.
//! - **global**: the wheel of a [`GlobalTimer`], a thread that does nothing else, and waits with mio.
//!
//! The resolution is one millisecond. A timer is never early. It is late by what is left of its millisecond, by the up to one more that mio
//! rounds a wait up to on Linux and Windows, and by the time until whoever drives it gets to run.

mod global;
pub mod local;
mod timer;
mod watch;

pub use adaptif_gatotkaca_timers::TimerWheel;
pub use adaptif_gatotkaca_timers::contracts::{Deadline, TimerError};
pub use global::{GlobalTimer, TimerHandle};
pub use timer::{Timer, TimerScope};
