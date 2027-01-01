//! An executor of the calling thread: the thread in `block_on` runs the queue, and whoever else waits for the runtime waits for its turn.

use std::sync::Arc;

use loom::thread;

use super::rig::{Gate, Run, check};
use crate::block_on::block_on;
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
