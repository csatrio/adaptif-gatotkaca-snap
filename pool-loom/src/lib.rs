//! The files of `pool/src/`, built against loom's primitives: `sync.rs` here has the names of `pool/src/sync.rs` over loom's types.
//! So the models in `tests/models/` check the shipped code, and `pool/` itself has no loom switch.
//!
//! `pool/src/handle.rs` is not built here: it is the thread-local table of lanes around the pool, in safe code, and loom has no
//! destructor of a thread-local to race. The source's models `task_*` and `gk_arc_*` are of code that is not copied.

// The sources are built whole; the models call only part of them.
#![allow(dead_code, missing_docs, reason = "the files of `pool/src/`, of which the models use a part")]

#[path = "../../pool/src/bitmap.rs"]
pub mod bitmap;
#[path = "../../pool/src/blocking.rs"]
pub mod blocking;
#[path = "../../pool/src/idle.rs"]
pub mod idle;
#[path = "../../pool/src/lanes.rs"]
pub mod lanes;
#[path = "../../pool/src/ring.rs"]
pub mod ring;
#[path = "../../pool/src/sleepers.rs"]
pub mod sleepers;
#[path = "../../pool/src/slots.rs"]
pub mod slots;
pub mod sync;
