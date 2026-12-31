//! The reactor of Gatotkaca Snap: sockets, signals and timers, watched by whichever thread has nothing else to do.
//!
//! Adapted from [`async-io`](https://github.com/smol-rs/async-io) and [`async-net`](https://github.com/smol-rs/async-net), whose behaviour it
//! keeps. The differences: a [`Reactor`] is a value and not a static, and it can be stopped.

mod buf;
mod connect;
mod driver;
mod options;
mod poller;
mod reactor;
mod readiness;
mod signals;
mod slab;
mod socket;
mod source;
mod sys;
#[forbid(unsafe_code)]
pub mod timers;

#[cfg(unix)]
pub use buf::recv_buf_from_unix;
pub use buf::{read_buf, read_buf_at, recv_buf, recv_buf_from};
#[cfg(windows)]
pub use buf::{recv_cut, recv_from_cut};
pub use connect::{bind_tcp, bind_udp, listen_tcp, open_tcp};
#[cfg(unix)]
pub use connect::{bind_unix_datagram, listen_unix, open_unix, start_unix};
pub use driver::Parker;
pub use options::{ApplyOptions, AsSocketHandle, time_limits};
pub use reactor::{Reactor, Stopped};
pub use readiness::{Readiness, Registration};
pub use signals::SignalListener;
pub use socket::{Async, Socket, accept_tcp};
pub use source::Ready;
#[cfg(unix)]
pub use sys::peer_credentials;

use std::sync::{Mutex, MutexGuard, PoisonError};

/// Nothing here runs foreign code under a lock, so a poisoned one does not mean broken state.
fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}
