//! What a runtime is built from.

use std::num::NonZeroUsize;

/// Settings a snap runtime is built from. `None` leaves the choice to the implementation.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct RuntimeConfig {
    /// Threads that run async tasks. A runtime of the calling thread has one and does not use this.
    pub worker_threads: Option<NonZeroUsize>,
    /// Upper bound of the blocking pool's threads. A runtime may bound by the same number how many of its task threads block in place at
    /// one time.
    pub max_blocking_threads: Option<NonZeroUsize>,
}
