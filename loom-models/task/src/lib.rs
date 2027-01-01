//! The module `task` of `gatotkaca-snap-core` under loom: the files of its `src/task/`, as they are shipped, beside a module `sync` that
//! has loom's types where the shipped one has std's. Nothing of the task is copied here. The models are in `models`.

#![allow(dead_code, reason = "the models use a part of the crate")]

mod task;

#[cfg(test)]
mod models;

pub use gatotkaca_snap_contracts::task::JoinError;
pub use task::{AbortHandle, JoinHandle, Runnable, Schedule, spawn, spawn_here, spawn_local};
