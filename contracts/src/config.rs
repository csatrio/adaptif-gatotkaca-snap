//! Runtime configuration.

use std::num::NonZeroUsize;

/// Settings a snap runtime is built from. `None` leaves the choice to the implementation.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct RuntimeConfig {
    /// Threads that run async tasks.
    pub worker_threads: Option<NonZeroUsize>,
    /// Upper bound of the blocking pool's threads.
    pub max_blocking_threads: Option<NonZeroUsize>,
}
