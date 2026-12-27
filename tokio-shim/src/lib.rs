//! The part of [tokio](https://github.com/tokio-rs/tokio)'s API that `gatotkaca-web`, `reqwest` and their dependencies need, on Gatotkaca Snap.
//!
//! The package is named `tokio` and used through `[patch.crates-io]`. Names, signatures and promises are tokio's; the runtime underneath is
//! snap's, and sockets behave as snap's do, which follow smol. What is not here is an error of the compiler, not a surprise at run time.
//!
//! The files of [`io`] but its root, and of [`time`] but its root and `sleep`, are copies of tokio 1.55.0 (`scripts/vendor.py`).

// rustfmt and clippy leave the copies alone: they stay equal to tokio's.

#[macro_use]
mod macros;
mod loom;
mod trace;
mod util;

#[cfg(feature = "fs")]
pub mod fs;
pub mod io;
#[cfg(feature = "net")]
pub mod net;
#[cfg(feature = "rt")]
pub mod runtime;
#[cfg(feature = "sync")]
pub mod sync;
pub mod task;
#[cfg(feature = "time")]
pub mod time;

#[cfg(feature = "rt")]
pub use task::spawn;

/// Used by the tests in tokio's files.
#[cfg(test)]
fn is_unpin<T: Unpin>() {}

/// What a thread without a runtime is told, in tokio's words.
#[cfg(any(feature = "rt", feature = "net", feature = "time", feature = "fs"))]
const NO_RUNTIME: &str = "there is no reactor running, must be called from the context of a Tokio 1.x runtime";

/// The runtime of this thread.
#[cfg(any(feature = "rt", feature = "net", feature = "time", feature = "fs"))]
#[track_caller]
fn current() -> adaptif_gatotkaca_snap::SnapHandle {
    adaptif_gatotkaca_snap::SnapHandle::try_current().unwrap_or_else(|| panic!("{NO_RUNTIME}"))
}
