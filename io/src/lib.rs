//! The reactors of Gatotkaca Snap: sockets, timers and signals, each watched by the thread that sleeps in it.
//!
//! Adapted from [`async-io`](https://github.com/smol-rs/async-io) and [`async-net`](https://github.com/smol-rs/async-net), whose behaviour it
//! keeps for a socket. The differences: there is a reactor for each worker of a runtime ([`Reactors`]) instead of one for the process, a socket
//! joins one at its first wait, and they can be stopped.

mod connect;
mod parker;
mod reactor;
mod reactors;
mod readiness;
mod signals;
mod slab;
mod socket;
mod source;
mod sys;
mod watch;

pub use connect::{ListenConfig, bind_tcp};
pub use parker::Parker;
pub use reactor::Stopped;
pub use reactors::{Reactors, TimerId};
pub use readiness::{Readiness, Registration};
pub use signals::SignalListener;
pub use socket::{Async, Socket};
pub use source::Ready;
#[cfg(unix)]
pub use sys::peer_credentials;

use std::sync::{Mutex, MutexGuard, PoisonError};

/// Nothing here runs foreign code under a lock, so a poisoned one does not mean broken state.
fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}
