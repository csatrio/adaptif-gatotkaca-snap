//! Gatotkaca Snap: a desktop-oriented mock runtime for Gatotkaca products, built for short compile times.
//!
//! The runtime is not implemented yet. So far the crate re-exports its internal [`contracts`].

pub use adaptif_gatotkaca_snap_contracts as contracts;

// Declared ahead of the code that uses them. Remove each line with its first real use.
use adaptif_gatotkaca_runtime as _;
use adaptif_gatotkaca_threadpool as _;
