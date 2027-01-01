//! `gatotkaca-snap-core` under loom, for the models of the executor: the reactor model of `snap-loom-io` at the root, as the shipped
//! crate has it, with the task model of `snap-loom-task` as the module `task`.

#![allow(unused_imports, reason = "the models use a part of the crate")]

pub use gatotkaca_snap_io::*;
pub use gatotkaca_snap_task as task;
