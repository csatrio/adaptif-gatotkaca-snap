//! One binary, as in `gatotkaca-web`: cargo links and runs each file of `tests/` by itself, one after another.
//!
//! The tests of the lane table, the state word and the bitmap are those of `adaptif-gatotkaca-threadpool` (`tests/unit/`), on the
//! public paths of the crate. Those of the owner's pop, the batch steal and the sleepers are new, as the operations are. Those of the blocking
//! pool are the source's (`tests/unit/blocking.rs`, `tests/pool.rs`), with a job of their own in place of its closure and join handle.

#![allow(clippy::unwrap_used, clippy::expect_used, reason = "in a test, a missing value is the failure")]

mod bitmap;
mod blocking;
mod idle;
mod lanes;
mod ring;
mod sleepers;
mod sync;
