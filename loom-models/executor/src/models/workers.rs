//! An executor of the pool, with one worker unless a model says otherwise: a task that comes, or is woken, against the worker that goes to
//! sleep, and against the shutdown.

use std::sync::Arc;

use loom::thread;

use adaptif_gatotkaca_runtime::readiness::{GatotkacaReadiness, GatotkacaRegistration};
use gatotkaca_snap_core::Readiness;

use super::rig::{Gate, Run, check};
use crate::budget::YieldNow;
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

/// A task that is spawned while the runtime shuts down is run, or dropped, and never left behind.
#[test]
fn stop_races_spawn() {
    check(Some(2), || {
        let run = Run::new(Flavor::Pool, 1);
        let spawns = thread::spawn({
            let run = run.clone();
            move || drop(run.executor.spawn(run.future(None)))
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

/// A task that waits is woken while the runtime shuts down: its future is dropped once, by the worker or by the shutdown.
#[test]
fn stop_races_wake() {
    check(Some(2), || {
        let run = Run::new(Flavor::Pool, 1);
        let gate = Arc::new(Gate::default());
        drop(run.executor.spawn(run.future(Some(gate.clone()))));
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

/// The runtime shuts down while its worker runs a task and goes to sleep: the worker leaves.
#[test]
fn stop_races_sleep_of_the_worker() {
    check(Some(2), || {
        let run = Run::new(Flavor::Pool, 1);
        drop(run.executor.spawn(run.future(None)));
        let stops = thread::spawn({
            let run = run.clone();
            move || run.shut_down(false)
        });
        stops.join().unwrap();
        run.end();
    });
}

/// Work for the blocking pool that comes while the runtime shuts down is done, or dropped.
#[test]
fn stop_races_spawn_blocking() {
    check(Some(2), || {
        let run = Run::new(Flavor::Pool, 1);
        let spawns = thread::spawn({
            let run = run.clone();
            move || drop(run.executor.spawn_blocking(run.work(), false))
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

/// A task of one worker spawns two, with two workers: the first is the next one of its thread, the second puts it into the lane, and the
/// other worker is woken for it while it goes to sleep. All of them run.
#[test]
fn a_task_spawns_two_for_two_workers() {
    check(Some(2), || {
        let run = Run::new(Flavor::Pool, 2);
        let spawned = Arc::new(Gate::default());
        let (first, second, executor) = (run.future(None), run.future(None), run.executor.clone());
        drop(run.executor.spawn({
            let spawned = spawned.clone();
            async move {
                drop(executor.spawn(first));
                drop(executor.spawn(second));
                spawned.open();
            }
        }));
        // A runtime that shuts down takes no new task.
        spawned.pass();
        run.shut_down(true);
        assert_eq!(run.ran(), 2);
        run.end();
    });
}

/// A task spawns another and then blocks in place until that one has run: the worker gives its place to a new thread, which runs it.
#[test]
fn block_in_place_gives_the_place_away() {
    check(Some(2), || {
        let run = Run::new(Flavor::Pool, 1);
        let (spawned, done) = (Arc::new(Gate::default()), Arc::new(Gate::default()));
        let (other, executor) = (run.future(None), run.executor.clone());
        drop(run.executor.spawn({
            let spawned = spawned.clone();
            async move {
                drop(executor.spawn({
                    let done = done.clone();
                    async move {
                        other.await;
                        done.open();
                    }
                }));
                spawned.open();
                executor.block_in_place(|| done.pass());
            }
        }));
        // A runtime that shuts down takes no new task.
        spawned.pass();
        run.shut_down(true);
        assert_eq!(run.ran(), 1);
        run.end();
    });
}

/// A task that gives way once, and goes to the end of its worker's lane, while another is spawned from outside: both run.
#[test]
fn spawn_races_a_task_that_yields() {
    check(Some(2), || {
        let run = Run::new(Flavor::Pool, 1);
        let counted = run.future(None);
        drop(run.executor.spawn(async move {
            YieldNow::default().await;
            counted.await;
        }));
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

/// A task waits for an object to be readable, which it becomes while the worker goes to sleep. The worker polls the reactor while it
/// sleeps: it sees the event itself, puts the task into its own lane, and wakes up for it.
#[test]
fn an_event_races_sleep_of_the_worker() {
    /// The poller of the models touches no object.
    const OBJECT: i32 = 5;
    check(Some(2), || {
        let run = Run::new(Flavor::Pool, 1);
        let reactor = run.executor.reactor.clone();
        // SAFETY: the poller of the models touches no object.
        let registration = unsafe { Readiness::new(reactor.clone()).register(OBJECT) }.unwrap();
        let counted = run.future(None);
        drop(run.executor.spawn(async move {
            registration.readable().await.unwrap();
            counted.await;
        }));
        let tells = thread::spawn(move || gatotkaca_snap_core::os_of(&reactor).set(OBJECT, true, false));
        tells.join().unwrap();
        run.shut_down(true);
        assert_eq!(run.ran(), 1);
        run.end();
    });
}
