//! The lock-free queues of Gatotkaca Snap and its blocking pool, adapted from `adaptif-gatotkaca-threadpool` (see `NOTICE`).
//!
//! [`BlockingPool`] is a pool of threads for blocking work, which grows and shrinks on demand. Its jobs are of the caller's own
//! type, a [`Job`]; each thread that spawns has a lane of its own into the pool.
//!
//! [`ring`] makes a ring of jobs as an [`Owner`], which pushes and takes the oldest job, and a [`Stealer`], with which other threads
//! take half of the jobs at once. A work-stealing scheduler gives each of its threads one. [`Sleepers`] is the other half of such a
//! scheduler: which of its workers sleep, which search, and whom a new job wakes.
//!
//! The other modules are what the pool is built from. They are public for the tests and the loom models, and no promise: the pool
//! beneath [`BlockingPool`] (`blocking`), a table of rings with one lane for each producer (`lanes`), the state word of idle workers
//! (`idle`), a bitmap and the workers' slots (`bitmap`, `slots`), and the primitives all of them use (`sync`).
//!
//! The crate holds the unsafe code of the queues so that the crates above it need none. Its one dependency is `crossbeam-utils`, for
//! the padding and the backoff.

#[doc(hidden)]
pub mod bitmap;
#[doc(hidden)]
pub mod blocking;
mod handle;
#[doc(hidden)]
pub mod idle;
#[doc(hidden)]
pub mod lanes;
mod ring;
mod sleepers;
#[doc(hidden)]
pub mod slots;
#[doc(hidden)]
pub mod sync;

pub use blocking::{Config, Job};
pub use handle::{BlockingPool, Stats, thread_lanes};
pub use ring::{MAX_RING, MIN_RING, Owner, Pop, Stealer, ring};
pub use sleepers::{MAX_WORKERS, Sleepers};
