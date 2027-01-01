//! The module `task` of `gatotkaca-snap-core` under loom: its files, as they are shipped, beside a module `sync` that has loom's types
//! where the shipped one has std's. Nothing of the task is copied here.

#[path = "../../../../gatotkaca-snap-core/src/task/api.rs"]
mod api;
#[path = "../../../../gatotkaca-snap-core/src/task/cell.rs"]
mod cell;
#[path = "../../../../gatotkaca-snap-core/src/task/handle.rs"]
mod handle;
#[path = "../../../../gatotkaca-snap-core/src/task/local.rs"]
mod local;
#[path = "../../../../gatotkaca-snap-core/src/task/raw.rs"]
mod raw;
mod sync;

pub use api::{Schedule, spawn, spawn_here, spawn_local};
pub use gatotkaca_snap_contracts::task::JoinError;
pub use handle::{AbortHandle, JoinHandle};
pub use raw::Runnable;
