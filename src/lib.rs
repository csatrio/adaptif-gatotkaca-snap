//! Gatotkaca Snap: a desktop-oriented mock runtime for Gatotkaca products, built for short compile times.
//!
//! Tasks run on one pool of threads, each of which serves any number of waiting tasks, and blocking calls on another. A thread that has no
//! task to run, or is in `block_on`, waits for I/O and signals itself, as in smol; one more thread does so when they are all busy.

#[cfg(doctest)]
#[doc = include_str!("../README.md")]
struct Readme;

/// The tests name the crate as its users do.
#[cfg(test)]
extern crate self as adaptif_gatotkaca_snap;

mod block_on;
pub mod budget;
mod cancellation;
mod context;
mod executor;
pub mod fs;
mod handle;
mod interface;
pub mod net;
mod primitives;
mod queues;
mod runtime;
mod sync;
mod task_local;
#[cfg(test)]
mod tests;
pub mod timers;

pub use gatotkaca_snap_contracts as contracts;
pub use gatotkaca_snap_contracts::config::RuntimeConfig;
pub use gatotkaca_snap_contracts::task::JoinError;
pub use gatotkaca_snap_core::task::AbortHandle;

pub use cancellation::{CancellationToken, Cancelled};
pub use context::EnterGuard;
pub use fs::SnapFs;
pub use handle::{JoinHandle, SnapHandle};
pub use interface::{BlockingPool, Listener, Signals};
pub use net::SnapNet;
pub use runtime::SnapRuntime;
pub use task_local::{LocalKey, Scope};
