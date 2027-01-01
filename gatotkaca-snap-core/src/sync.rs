//! What the threads of a reactor share its state through, and what they wait with, named in one place. Here they are std's. The models of
//! `loom-models/io` compile `reactor.rs`, `source.rs`, `driver.rs` and `readiness.rs` with a module of this name that has loom's, which tries
//! every order of the operations on them. The other files, and every `Arc`, use std's directly.

pub(crate) use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
pub(crate) use std::sync::{Condvar, Mutex, MutexGuard, PoisonError, TryLockError};
pub(crate) use std::time::Instant;
pub(crate) use std::{thread, thread_local};
