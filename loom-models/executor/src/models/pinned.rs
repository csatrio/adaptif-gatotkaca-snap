//! The thread of the tasks that stay on one thread. Such a task fails, and leaks its future, if another thread polls or drops it
//! (`gatotkaca-snap-core/src/task/local.rs`): so "each future is dropped once" says here that its own thread dropped it.

use std::sync::Arc;

use loom::thread;

use super::rig::{Gate, Run, check};
use crate::executor::Flavor;

fn spawn_pinned(run: &Arc<Run>, gate: Option<Arc<Gate>>) {
    let future = run.future(gate);
    drop(run.executor.spawn_pinned(0, move || future));
}

/// A task that comes while the thread has run its last one and goes to wait: the thread runs it.
#[test]
fn spawn_races_park_of_the_pinned_thread() {
    check(Some(2), || {
        let run = Run::new(Flavor::Pool, 1);
        // Starts the thread.
        spawn_pinned(&run, None);
        let spawns = thread::spawn({
            let run = run.clone();
            move || spawn_pinned(&run, None)
        });
        spawns.join().unwrap();
        run.shut_down(true);
        assert_eq!(run.ran(), 2);
        run.end();
    });
}

/// A task that is woken from outside while its thread, which has just polled it, goes to wait: the thread polls it again.
#[test]
fn wake_races_park_of_the_pinned_thread() {
    check(Some(2), || {
        let run = Run::new(Flavor::Pool, 1);
        let gate = Arc::new(Gate::default());
        spawn_pinned(&run, Some(gate.clone()));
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

/// A task that comes while the runtime shuts down: what makes its future is dropped, or the future on its thread, and the thread ends.
#[test]
fn stop_races_spawn_pinned() {
    check(Some(2), || {
        let run = Run::new(Flavor::Pool, 1);
        let spawns = thread::spawn({
            let run = run.clone();
            move || spawn_pinned(&run, None)
        });
        let stops = thread::spawn({
            let run = run.clone();
            move || run.shut_down(false)
        });
        spawns.join().unwrap();
        stops.join().unwrap();
        run.end();
    });
}

/// A task that waits is woken while the runtime shuts down: its future is dropped once, on its thread.
#[test]
fn stop_races_wake_of_a_pinned_task() {
    check(Some(2), || {
        let run = Run::new(Flavor::Pool, 1);
        let gate = Arc::new(Gate::default());
        spawn_pinned(&run, Some(gate.clone()));
        let waker = gate.waker();
        let wakes = thread::spawn(move || waker.wake());
        let stops = thread::spawn({
            let run = run.clone();
            move || run.shut_down(false)
        });
        wakes.join().unwrap();
        stops.join().unwrap();
        assert_eq!(run.ran(), 0);
        // With the waker that the task may have left in another poll.
        drop(gate);
        run.end();
    });
}

/// The same while the thread runs already, and has been told to end: the task is counted for it before the shutdown refuses it, so whoever
/// drops it there tells the thread, which waits for its last task.
#[test]
fn stop_races_spawn_for_a_pinned_thread_that_runs() {
    check(Some(2), || {
        let run = Run::new(Flavor::Pool, 1);
        spawn_pinned(&run, None);
        let spawns = thread::spawn({
            let run = run.clone();
            move || spawn_pinned(&run, None)
        });
        let stops = thread::spawn({
            let run = run.clone();
            move || run.shut_down(false)
        });
        spawns.join().unwrap();
        stops.join().unwrap();
        run.end();
    });
}

/// The task pool has one thread, and a worker and the thread of pinned tasks both want it. Whichever does not get it has its tasks
/// refused, with the reason, and a clean shutdown does not wait for them: the look for what is stranded comes after the role was added and
/// after it was taken, whichever is last. Against the pool of the models, which keeps no idle thread.
#[test]
fn a_thread_that_is_refused_races_the_one_that_starts() {
    check(Some(2), || {
        let run = Run::with_threads(Flavor::Pool, 1, Some(1));
        let spawns = thread::spawn({
            let run = run.clone();
            move || run.executor.spawn(run.future(None))
        });
        let pins = thread::spawn({
            let run = run.clone();
            move || {
                let future = run.future(None);
                run.executor.spawn_pinned(0, move || future)
            }
        });
        let (task, pinned) = (spawns.join().unwrap(), pins.join().unwrap());
        run.shut_down(true);
        assert!(task.is_finished() && pinned.is_finished());
        assert!(run.ran() >= 1, "the one thread ran what was its own");
        drop((task, pinned));
        run.end();
    });
}
