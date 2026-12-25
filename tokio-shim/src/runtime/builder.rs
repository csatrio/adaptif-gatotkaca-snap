//! Settings of a runtime.

use std::io;
use std::num::NonZeroUsize;

use adaptif_gatotkaca_snap::{RuntimeConfig, SnapRuntime};

use super::Runtime;

/// Builds a [`Runtime`].
#[derive(Debug)]
pub struct Builder {
    current_thread: bool,
    config: RuntimeConfig,
}

impl Builder {
    /// For a runtime whose tasks run on the thread that is in `block_on`.
    pub fn new_current_thread() -> Self {
        Self { current_thread: true, config: RuntimeConfig::default() }
    }

    /// For a runtime whose tasks run on a pool.
    #[cfg(feature = "rt-multi-thread")]
    pub fn new_multi_thread() -> Self {
        Self { current_thread: false, config: RuntimeConfig::default() }
    }

    /// Does nothing: snap always has I/O and timers.
    pub fn enable_all(&mut self) -> &mut Self {
        self
    }

    /// How many threads poll tasks. Without effect on a current-thread runtime.
    ///
    /// # Panics
    ///
    /// Panics for zero.
    #[track_caller]
    pub fn worker_threads(&mut self, val: usize) -> &mut Self {
        assert!(val > 0, "Worker threads cannot be set to 0");
        self.config.worker_threads = NonZeroUsize::new(val);
        self
    }

    /// How many threads run blocking calls at most.
    ///
    /// # Panics
    ///
    /// Panics for zero.
    #[track_caller]
    pub fn max_blocking_threads(&mut self, val: usize) -> &mut Self {
        assert!(val > 0, "Max blocking threads cannot be set to 0");
        self.config.max_blocking_threads = NonZeroUsize::new(val);
        self
    }

    /// The runtime.
    ///
    /// # Errors
    ///
    /// The system's error if it refuses a thread.
    pub fn build(&mut self) -> io::Result<Runtime> {
        let build = if self.current_thread { SnapRuntime::current_thread } else { SnapRuntime::new };
        build(&self.config).map(Runtime::from_snap)
    }
}
