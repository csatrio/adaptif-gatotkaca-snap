//! `gatotkaca-snap-task` under loom: the files of its `src/`, as they are shipped, beside a module `sync` that has loom's types where
//! the crate's own has std's. Nothing of the task is copied here. The models are in `models`.

#![allow(dead_code, reason = "the models use a part of the crate")]

#[path = "../../../gatotkaca-snap-task/src/api.rs"]
mod api;
#[path = "../../../gatotkaca-snap-task/src/cell.rs"]
mod cell;
#[path = "../../../gatotkaca-snap-task/src/handle.rs"]
mod handle;
#[path = "../../../gatotkaca-snap-task/src/local.rs"]
mod local;
#[path = "../../../gatotkaca-snap-task/src/raw.rs"]
mod raw;
mod sync;

#[cfg(test)]
mod models;

pub use api::{Schedule, spawn, spawn_here, spawn_local};
pub use gatotkaca_snap_contracts::task::JoinError;
pub use handle::{AbortHandle, JoinHandle};
pub use raw::Runnable;
