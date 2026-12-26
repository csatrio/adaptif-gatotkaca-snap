//! loom models of `pool/`: one binary, a module for each subject. Run with `just loom`.
//!
//! Each model races one pair of operations, in spawned threads, on the smallest ring that still has the boundary in question. A
//! thief makes one attempt and stops at `Busy`: no retry loop, so loom explores the races, not schedules of spinning threads.
//!
//! What loom does not show here: it does not explore every reordering that `Relaxed` permits (the loads of `slots` and `mask` after
//! a claim rest on the written argument in `pool/src/ring.rs`), and it does not see a read of a freed slot array as such: `just
//! miri` runs the thread tests of `pool/tests/` for that.

#![allow(clippy::unwrap_used, clippy::expect_used, reason = "in a model, a missing value is the failure")]

mod bitmap;
mod blocking;
mod handshake;
mod lanes;
mod ring;
mod sleepers;

use std::sync::{
    Arc,
    atomic::{AtomicUsize, Ordering::Relaxed},
};

/// Check `f` under every schedule with at most three preemptions (`LOOM_MAX_PREEMPTIONS` sets another bound; the source's models
/// run with two, and all of these together take ten seconds with three), and that there was more than one schedule. Nothing from
/// the environment ends the run early. `LOOM_SCHEDULES=1` with `--nocapture` prints how many schedules each model had.
fn model(f: impl Fn() + Sync + Send + 'static) {
    model_with(3, f);
}

/// As [`model`], with at most `preemptions`.
fn model_with(preemptions: usize, f: impl Fn() + Sync + Send + 'static) {
    let mut builder = loom::model::Builder::new();
    if builder.preemption_bound.is_none() {
        builder.preemption_bound = Some(preemptions);
    }
    builder.max_permutations = None;
    builder.max_duration = None;
    builder.checkpoint_file = None;
    let runs = Arc::new(AtomicUsize::new(0));
    let counted = runs.clone();
    builder.check(move || {
        counted.fetch_add(1, Relaxed);
        f();
    });
    let runs = runs.load(Relaxed);
    assert!(runs > 1, "one schedule: the model races nothing");
    if std::env::var_os("LOOM_SCHEDULES").is_some() {
        println!("{} schedules: {runs}", std::thread::current().name().unwrap_or("?"));
    }
}
