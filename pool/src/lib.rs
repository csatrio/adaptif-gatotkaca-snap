//! The lock-free queues of Gatotkaca Snap, adapted from `adaptif-gatotkaca-threadpool` (see `NOTICE`).
//!
//! [`ring`] makes a ring of jobs as an [`Owner`], which pushes and takes the oldest job, and a [`Stealer`], with which other threads
//! take half of the jobs at once. A work-stealing scheduler gives each of its threads one.
//!
//! The other modules are what a pool of blocking threads is built from. They are public for the tests and the loom models, and no
//! promise: a table of rings with one lane for each producer (`lanes`), the state word of idle workers (`idle`), a bitmap
//! (`bitmap`), and the primitives all of them use (`sync`).
//!
//! The crate holds the unsafe code of the queues so that the crates above it need none. Its one dependency is `crossbeam-utils`, for
//! the padding and the backoff.

#[doc(hidden)]
pub mod bitmap;
#[doc(hidden)]
pub mod idle;
#[doc(hidden)]
pub mod lanes;
mod ring;
#[doc(hidden)]
pub mod sync;

pub use ring::{MAX_RING, MIN_RING, Owner, Pop, Stealer, ring};
