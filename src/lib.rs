//! Gatotkaca Snap: a desktop-oriented mock runtime for Gatotkaca products, built for short compile times.
//!
//! One thread waits for I/O, timers and signals. Tasks run on one pool of threads, each of which serves any number of waiting tasks, and
//! blocking calls on another.

mod block_on;
pub mod budget;
mod cancellation;
mod context;
mod executor;
mod handle;
mod runtime;
mod sync;
#[cfg(test)]
mod tests;

pub use adaptif_gatotkaca_snap_contracts as contracts;
pub use adaptif_gatotkaca_snap_contracts::config::RuntimeConfig;
pub use adaptif_gatotkaca_snap_contracts::task::JoinError;
pub use adaptif_gatotkaca_snap_task::AbortHandle;

pub use cancellation::{CancellationToken, Cancelled};
pub use context::EnterGuard;
pub use handle::{JoinHandle, SnapHandle};
pub use runtime::SnapRuntime;
