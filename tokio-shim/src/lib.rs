//! The part of [tokio](https://github.com/tokio-rs/tokio)'s API that `gatotkaca-web`, `reqwest` and their dependencies need, on Gatotkaca Snap.
//!
//! The package is named `tokio` and used through `[patch.crates-io]`. The API is that of `adaptif-gatotkaca-tokio-shim`, which knows no runtime.
//! Here snap implements its traits, and [`tokio!`](adaptif_gatotkaca_tokio_shim::tokio!) writes tokio's modules on it. Names, signatures and
//! promises are tokio's; sockets behave as snap's do, which follow smol.

// `tokio!` defines the names by which the linker finds the budget. Nothing written here is unsafe, and every module forbids it.
#![deny(unsafe_code)]

#[cfg(feature = "net")]
mod net_impl;
mod runtime_impl;
mod task_impl;

pub use runtime_impl::Backend;

adaptif_gatotkaca_tokio_shim::tokio!(crate::Backend);
