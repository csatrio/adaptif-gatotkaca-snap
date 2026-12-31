//! Who drives the timers. The timers themselves, a hierarchical timing wheel, are those of `adaptif-gatotkaca-timers` ([`shared`]), which has no
//! thread and no clock: this module brings both.
//!
//! No timer, handle, deadline or error is a type of our own: each timer is a [`Timer`](shared::Timer) with a [`TimerHandle`](shared::TimerHandle), so that it can
//! be in the wheel of any runtime that uses that crate, and one of theirs in ours. What drives it is a matter of the wheel it is in:
//!
//! - **global**: the wheel of a [`GlobalTimer`], a thread that does nothing else. Its [`handle`](GlobalTimer::handle) makes them.
//! - **local**: a wheel of the thread that polls it, driven by that thread's own polls ([`local`]). [`GlobalTimer::settle`] puts it there.
//!
//! The resolution is one millisecond. A timer is never early. It is late by what is left of its millisecond, by the up to one more that mio
//! rounds a wait up to on Linux and Windows, and by the time until whoever drives it gets to run.

mod global;
pub mod local;
mod watch;

pub use adaptif_gatotkaca_timers as shared;
pub use global::GlobalTimer;
