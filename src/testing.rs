//! Access for the tests of `tests/runtime/` to what is not public: the lanes of the executor, the threads that the system is made to refuse,
//! and the children a token remembers. Not part of the interface: names and signatures may change at any time.

use std::sync::atomic::Ordering::SeqCst;

use crate::cancellation::CancellationToken;
use crate::handle::SnapHandle;

pub use crate::queues::{Queues, SHARED_EVERY, Search};

/// As if the system refused the task pool's threads past `limit`; `None` lifts it.
pub fn refuse_threads_past(limit: Option<usize>) {
    crate::executor::refuse_threads_past(limit);
}

/// As if the system refused the threads of both pools of `handle`.
pub fn refuse_pools(handle: &SnapHandle, refuse: bool) {
    handle.executor.refuses_pools.store(refuse, SeqCst);
}

/// Workers that sleep, and threads that gave their place away.
pub fn places(handle: &SnapHandle) -> (usize, usize) {
    handle.executor.places()
}

/// Threads in `block_on` that would run the queue if they could.
pub fn waiting_drivers(handle: &SnapHandle) -> usize {
    handle.executor.waiting_drivers()
}

/// How many children the token remembers.
pub fn children(token: &CancellationToken) -> usize {
    token.children()
}
