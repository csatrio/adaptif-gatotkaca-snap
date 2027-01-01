//! An executor of the pool, with one worker unless a model says otherwise: a task that comes, or is woken, against the worker that goes to
//! sleep, and against the shutdown.

use std::sync::Arc;

use loom::thread;

use super::rig::{Gate, Run, check};
use crate::executor::Flavor;

/// A task that is spawned from outside while the worker has run its last one and goes to sleep: the worker runs it.
#[test]
fn spawn_races_sleep_of_the_worker() {
    check(Some(2), || {
        let run = Run::new(Flavor::Pool, 1);
        // Starts the worker.
        drop(run.executor.spawn(run.future(None)));
        let spawns = thread::spawn({
            let run = run.clone();
            move || drop(run.executor.spawn(run.future(None)))
        });
        spawns.join().unwrap();
        run.shut_down(true);
        assert_eq!(run.ran(), 2);
        run.end();
    });
}

/// A task that is woken from outside while the worker, which has just polled it, goes to sleep: the worker polls it again.
#[test]
fn wake_races_sleep_of_the_worker() {
    check(Some(2), || {
        let run = Run::new(Flavor::Pool, 1);
        let gate = Arc::new(Gate::default());
        drop(run.executor.spawn(run.future(Some(gate.clone()))));
        let wakes = thread::spawn(move || {
            let waker = gate.waker();
            gate.open();
            waker.wake();
        });
        wakes.join().unwrap();
        run.shut_down(true);
        assert_eq!(run.ran(), 1);
        run.end();
    });
}
