//! What the threads of a runtime share its state through, and what they wait with, named in one place. Here they are std's. The models of
//! `loom-models/executor` compile `queues.rs`, `executor.rs`, `block_on.rs`, `context.rs`, `budget.rs`, `cancellation.rs` and `sync.rs` with a
//! module of this name that has loom's, which tries every order of the operations on them. The other files, and every `Arc`, use std's
//! directly.

/// A model has to take the same way twice, so it has a map with an order there.
pub(crate) use std::collections::HashMap;
pub(crate) use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering, fence};
pub(crate) use std::sync::{Condvar, Mutex, MutexGuard, PoisonError};
pub(crate) use std::time::Instant;
pub(crate) use std::{thread, thread_local};
