//! Structs and traits shared by the crates of Gatotkaca Snap, on the standard library alone.
//!
//! These are snap's internal seams. The runtime interface snap offers to its users is `adaptif-gatotkaca-runtime`, and the
//! blocking pool interface is `adaptif-gatotkaca-threadpool-interface`; neither is repeated here.
//!
//! - [`config`]: what a runtime is built from.
//! - [`error`]: the errors that snap's own code makes.
//! - [`socket`]: the options of a socket.
//! - [`task`]: spawning tasks and controlling them.

pub mod config;
pub mod error;
pub mod socket;
pub mod task;
