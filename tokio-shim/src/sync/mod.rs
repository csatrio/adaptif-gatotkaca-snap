//! Channels, [`Notify`] and [`Semaphore`], as tokio's behave. Written here on std's locks, without unsafe code: tokio links its waiters
//! through the waiting futures themselves, these are kept in a map by number.
//!
//! No waker is called, and no value of the caller's is dropped, while a lock is held.

#![forbid(unsafe_code)]

pub mod mpsc;
mod notify;
pub mod oneshot;
mod semaphore;
pub mod watch;

pub use notify::Notify;
pub use semaphore::{AcquireError, OwnedSemaphorePermit, Semaphore, TryAcquireError};

/// Named future types.
pub mod futures {
    pub use super::notify::Notified;
}
