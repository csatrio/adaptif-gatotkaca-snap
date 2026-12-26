//! The files of `pool/src/`, built against loom's primitives: `sync.rs` here has the names of `pool/src/sync.rs` over loom's types.
//! So the models in `tests/models/` check the shipped code, and `pool/` itself has no loom switch.
//!
//! Left for phase 2 of `temporary_planning/reactor-scheduler.md`, when the blocking pool (`pool.rs` of
//! `adaptif-gatotkaca-threadpool`) is copied: its models of the worker loop, from `tests/loom/blocking/loom_tests.rs` there:
//! `no_lost_wakeup`, `two_workers_two_jobs`, `growth_races_shutdown`, `parking_non_searcher_sees_the_job_left_behind`,
//! `shutdown_waits_for_a_late_leaver`, `keep_alive_leave_races_push`, `keep_alive_leave_races_shutdown`, `shutdown_races_push`,
//! `shutdown_keeps_earlier_mandatory_job`, with `tests/loom/pool_hooks.rs`. They need, in `sync.rs` here, what the pool's worker
//! takes from its own: `HAS_CLOCK`, `set_worker_pool`, `worker_pool`, `is_finished`. The models `task_*` and `gk_arc_*` are of code
//! that is not copied.

// The sources are built whole; the models call only part of them.
#![allow(dead_code, missing_docs, reason = "the files of `pool/src/`, of which the models use a part")]

#[path = "../../pool/src/bitmap.rs"]
pub mod bitmap;
#[path = "../../pool/src/idle.rs"]
pub mod idle;
#[path = "../../pool/src/lanes.rs"]
pub mod lanes;
#[path = "../../pool/src/ring.rs"]
pub mod ring;
pub mod sync;
