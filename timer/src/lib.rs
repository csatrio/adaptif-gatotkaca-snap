//! Timers on a hashed wheel: to set, move or cancel one costs the same however many there are.
//!
//! A [`Timer`] is one deadline: a future that can be set again, and disarmed, as often as one likes. It lives inside its owner and the wheel
//! links it by its address, so setting one allocates nothing. Its [`TimerScope`] says who drives it:
//!
//! - **local**: a wheel of the thread that polls it, driven by that thread's own polls ([`local`]). For timeouts of sockets.
//! - **global**: the wheel of a [`GlobalTimer`], a thread that does nothing else, and waits with mio.
//!
//! Both are the same [`TimerWheel`], which anyone may drive in another way.
//!
//! The resolution is one millisecond. A timer is never early. It is late by what is left of its millisecond, by the up to one more that mio
//! rounds a wait up to on Linux and Windows, and by the time until whoever drives it gets to run.
//!
//! Adapted from tokio's time driver, by way of the one in monoio-gatotkaca (`NOTICE`, `PARITY.md`). It follows the paper by Varghese and
//! Lauck, <http://www.cs.columbia.edu/~nahum/w6998/papers/ton97-timing-wheels.pdf>.

mod driver;
mod entry;
mod global;
mod level;
mod list;
pub mod local;
mod timer;
mod watch;
mod wheel;

pub use driver::{TimerHandle, TimerWheel};
pub use global::GlobalTimer;
pub use timer::{Timer, TimerScope};

/// The wheel of a timer has been stopped: the timer will not fire any more.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Stopped;

impl std::fmt::Display for Stopped {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("the timer wheel has been stopped")
    }
}

impl std::error::Error for Stopped {}
