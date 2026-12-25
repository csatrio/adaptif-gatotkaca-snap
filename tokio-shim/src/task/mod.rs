//! Asynchronous tasks.

#![forbid(unsafe_code)]

pub mod coop;
#[cfg(feature = "rt")]
mod error;
#[cfg(feature = "rt")]
mod join;
#[cfg(feature = "rt")]
mod spawn;

#[cfg(feature = "rt")]
pub use {
    coop::{consume_budget, unconstrained},
    error::JoinError,
    join::{AbortHandle, Id, JoinHandle},
    spawn::{LocalSet, block_in_place, spawn, spawn_blocking, spawn_local, yield_now},
};
