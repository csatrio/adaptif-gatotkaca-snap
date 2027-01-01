//! The handle of a runtime, as far as the executor needs it: in the place of `src/handle.rs`, which has the sockets and the files too.

use std::sync::Arc;

use crate::context;
use crate::executor::Executor;

#[derive(Clone)]
pub struct SnapHandle {
    pub(crate) executor: Arc<Executor>,
}

impl SnapHandle {
    pub(crate) fn of(executor: Arc<Executor>) -> Self {
        Self { executor }
    }

    /// As in `src/handle.rs`.
    pub fn may_block() -> bool {
        context::worker().is_none_or(|worker| worker.may_block)
    }
}

impl std::fmt::Debug for SnapHandle {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SnapHandle").finish_non_exhaustive()
    }
}
