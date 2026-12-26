//! One binary, as in `gatotkaca-web`: cargo links and runs each file of `tests/` by itself, one after another.
//!
//! The tests of the lane table, the state word and the bitmap are those of `adaptif-gatotkaca-threadpool` (`tests/unit/`), on the
//! public paths of the crate. Those of the owner's pop and the batch steal are new, as the operations are.

#![allow(clippy::unwrap_used, clippy::expect_used, reason = "in a test, a missing value is the failure")]

mod bitmap;
mod idle;
mod lanes;
mod ring;
mod sync;
