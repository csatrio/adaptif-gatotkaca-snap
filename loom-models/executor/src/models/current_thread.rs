//! An executor of the calling thread: the thread in `block_on` runs the queue, and whoever else waits for the runtime waits for its turn.

use std::sync::Arc;

use loom::thread;

use super::rig::{Gate, Run, check};
use crate::block_on::block_on;
use crate::budget::YieldNow;
use crate::executor::Flavor;

/// A task that is spawned from outside while the thread in `block_on` goes to wait for it: that thread is woken, and runs it.
#[test]
fn spawn_races_park_of_block_on() {
    check(Some(2), || {
        let run = Run::new(Flavor::CurrentThread, 1);
        let gate = Arc::new(Gate::default());
        let blocks = thread::spawn({
            let (run, gate) = (run.clone(), gate.clone());
            move || block_on(&run.executor, std::future::poll_fn(|cx| gate.poll(cx.waker())))
        });
        let spawns = thread::spawn({
            let run = run.clone();
            move || {
                let done = run.future(None);
                drop(run.executor.spawn(async move {
                    done.await;
                    gate.open_and_wake();
                }));
            }
        });
        blocks.join().unwrap();
        spawns.join().unwrap();
        assert_eq!(run.ran(), 1);
        run.shut_down(false);
        run.end();
    });
}

/// Two threads in `block_on`, each for a task of its own: one runs the queue, and the other takes over when that one is done, or is woken
/// by its task.
#[test]
fn block_on_races_block_on() {
    check(Some(2), || {
        let run = Run::new(Flavor::CurrentThread, 1);
        let [first, second] = [(); 2].map(|()| {
            let run = run.clone();
            thread::spawn(move || {
                let task = run.executor.spawn(run.future(None));
                block_on(&run.executor, async move { task.await.unwrap() });
            })
        });
        first.join().unwrap();
        second.join().unwrap();
        assert_eq!(run.ran(), 2);
        run.shut_down(false);
        run.end();
    });
}

/// A task that waits, polled once by a thread that was in `block_on` for a moment.
fn waiting_task(run: &Arc<Run>) -> (Arc<Gate>, gatotkaca_snap_core::task::JoinHandle<()>) {
    let gate = Arc::new(Gate::default());
    let task = run.executor.spawn(run.future(Some(gate.clone())));
    let polls = thread::spawn({
        let run = run.clone();
        move || block_on(&run.executor, YieldNow::default())
    });
    polls.join().unwrap();
    (gate, task)
}

/// The last task is woken while a thread waits in a clean shutdown for it: that thread runs it, and the shutdown ends.
#[test]
fn wake_races_drain() {
    check(Some(2), || {
        let run = Run::new(Flavor::CurrentThread, 1);
        let (gate, task) = waiting_task(&run);
        drop(task);
        let stops = thread::spawn({
            let run = run.clone();
            move || run.shut_down(true)
        });
        let wakes = thread::spawn(move || gate.open_and_wake());
        stops.join().unwrap();
        wakes.join().unwrap();
        assert_eq!(run.ran(), 1);
        run.end();
    });
}

/// A thread in `block_on` for a task, and another in a clean shutdown: either runs the task, and each hears of its end.
#[test]
fn block_on_races_drain() {
    check(Some(2), || {
        let run = Run::new(Flavor::CurrentThread, 1);
        let task = run.executor.spawn(run.future(None));
        let blocks = thread::spawn({
            let run = run.clone();
            move || block_on(&run.executor, async move { task.await.is_ok() })
        });
        let stops = thread::spawn({
            let run = run.clone();
            move || run.shut_down(true)
        });
        assert!(blocks.join().unwrap(), "a clean shutdown lets the task end");
        stops.join().unwrap();
        assert_eq!(run.ran(), 1);
        run.end();
    });
}

/// A thread in `block_on` for a task that waits, while the runtime shuts down without waiting: the task is cancelled, and the thread hears
/// of it.
#[test]
fn stop_races_block_on_of_a_task_that_waits() {
    check(Some(2), || {
        let run = Run::new(Flavor::CurrentThread, 1);
        let (gate, task) = waiting_task(&run);
        let blocks = thread::spawn({
            let run = run.clone();
            move || block_on(&run.executor, async move { task.await.is_err() })
        });
        let stops = thread::spawn({
            let run = run.clone();
            move || run.shut_down(false)
        });
        assert!(blocks.join().unwrap(), "the task was cancelled");
        stops.join().unwrap();
        drop(gate);
        assert_eq!(run.ran(), 0);
        run.end();
    });
}

/// The last task ends on a thread that stays in `block_on`, while another thread waits in a clean shutdown for its turn to run the queue:
/// it hears of the end, though the turn never comes.
#[test]
fn drain_races_the_last_task_on_another_thread() {
    check(Some(2), || {
        let run = Run::new(Flavor::CurrentThread, 1);
        let gate = Arc::new(Gate::default());
        drop(run.executor.spawn(run.future(None)));
        let blocks = thread::spawn({
            let (run, gate) = (run.clone(), gate.clone());
            move || block_on(&run.executor, std::future::poll_fn(|cx| gate.poll(cx.waker())))
        });
        let stops = thread::spawn({
            let run = run.clone();
            move || run.shut_down(true)
        });
        stops.join().unwrap();
        assert_eq!(run.ran(), 1);
        gate.open_and_wake();
        blocks.join().unwrap();
        drop(gate);
        run.end();
    });
}
