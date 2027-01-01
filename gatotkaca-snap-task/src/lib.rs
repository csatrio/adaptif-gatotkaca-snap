//! The task of Gatotkaca Snap, for building an executor.
//!
//! A task is a future with its state and its output in one allocation. Creating one gives a [`Runnable`], which polls the future
//! once, and a [`JoinHandle`], which awaits the output. When the future is woken, a new [`Runnable`] is handed to the task's
//! [`Schedule`].
//!
//! Adapted from [`async-task`](https://github.com/smol-rs/async-task). The main differences: dropping the join handle lets the task
//! run on, errors come back as a [`JoinError`], and the state machine is compiled once instead of once per future.

mod api;
mod cell;
mod handle;
mod local;
mod raw;
mod sync;

pub use api::{Schedule, spawn, spawn_here, spawn_local};
pub use gatotkaca_snap_contracts::task::JoinError;
pub use handle::{AbortHandle, JoinHandle};
pub use raw::Runnable;
