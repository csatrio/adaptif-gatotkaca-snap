//! The executor of `adaptif-gatotkaca-snap` under loom: `queues.rs`, `executor.rs`, `block_on.rs`, `context.rs`, `budget.rs`, `cancellation.rs`
//! and `sync.rs` of its `src/`, as they are shipped, beside a module `primitives` that has loom's types where the library's own has std's.
//!
//! Under them are the task and the reactor of the other two members, which are the shipped ones as well. The thread pool is the models' own
//! ([`pool`]): a job is a thread of loom. The handle of a runtime is the executor and nothing else (`handle`).

#![allow(dead_code, unused_imports, unreachable_pub, reason = "the models use a part of the library")]

/// `executor.rs` names the pool by its crate.
extern crate self as adaptif_gatotkaca_threadpool;

#[path = "../../../src/block_on.rs"]
mod block_on;
#[path = "../../../src/budget.rs"]
mod budget;
#[path = "../../../src/cancellation.rs"]
mod cancellation;
#[path = "../../../src/context.rs"]
mod context;
#[path = "../../../src/executor.rs"]
mod executor;
mod handle;
mod pool;
mod primitives;
#[path = "../../../src/queues.rs"]
mod queues;
#[path = "../../../src/sync.rs"]
mod sync;

#[cfg(test)]
mod models;

pub use pool::GkThreadPool;
