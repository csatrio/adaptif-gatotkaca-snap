//! A hashed timer wheel: to set, move or cancel a timer costs the same however many there are.
//!
//! A [`TimerWheel`] belongs to whoever waits for the system's events. It asks [`next_wake`](TimerWheel::next_wake) how long it may wait, and
//! calls [`process`](TimerWheel::process) when that time has come. A [`Timer`] is one deadline: a future that can be set again, and
//! disarmed, as often as one likes. It lives inside its owner and the wheel links it by its address, so setting one allocates nothing.
//!
//! The resolution is one millisecond. A timer is never early, and at most about a millisecond late, plus what the caller of `process` adds.
//!
//! Adapted from tokio's time driver, by way of the one in monoio-gatotkaca (`NOTICE`, `PARITY.md`). It follows the paper by Varghese and
//! Lauck, <http://www.cs.columbia.edu/~nahum/w6998/papers/ton97-timing-wheels.pdf>.

mod driver;
mod entry;
mod level;
mod list;
mod timer;
mod wheel;

pub use driver::TimerWheel;
pub use timer::Timer;

/// The wheel of a timer has been stopped: the timer will not fire any more.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Stopped;

impl std::fmt::Display for Stopped {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("the timer wheel has been stopped")
    }
}

impl std::error::Error for Stopped {}
