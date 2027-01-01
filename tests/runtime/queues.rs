//! The queues of the executor: lanes, the shared queue and the workers that sleep.

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering::SeqCst};
use std::task::{Wake, Waker};

use gatotkaca_snap_core::task::{self as task, Runnable, Schedule};

use adaptif_gatotkaca_snap::testing::{Queues, SHARED_EVERY, Search};

/// The tasks of this test are never polled.
struct Nowhere;

impl Schedule for Nowhere {
    fn schedule(&self, task: Runnable) {
        drop(task);
    }
}

fn idle_task(id: u64) -> Runnable {
    task::spawn(id, async {}, Arc::new(Nowhere)).0
}

#[derive(Default)]
struct Wakes(AtomicUsize);

impl Wake for Wakes {
    fn wake(self: Arc<Self>) {
        self.0.fetch_add(1, SeqCst);
    }
}

/// A worker that sleeps has looked at the shared queue and at the lanes. What is on its way from the one to the other at that moment it has
/// not seen, so whoever moves it says so, and before the task that it goes on with: that poll may take long.
#[test]
fn what_a_worker_takes_from_the_shared_queue_in_passing_is_announced_before_its_next_poll() {
    let queues = Queues::new(2);
    let (mut worker, mut sleeper) = (Search::new(0), Search::new(1));
    let wakes = Arc::new(Wakes::default());
    queues.sleep(&mut sleeper, &Waker::from(wakes.clone()));
    assert_eq!(queues.counts(), (0, 1), "one of the two is awake, and does not search");
    let mut ids = 0..;
    for id in ids.by_ref().take(SHARED_EVERY) {
        queues.push_own(0, idle_task(id));
    }
    for id in ids.take(2) {
        assert!(queues.push_shared(idle_task(id)));
    }
    let before = queues.own_len(0);
    let found: Vec<Runnable> = (0..SHARED_EVERY).filter_map(|_| queues.find(&mut worker)).collect();
    assert_eq!(found.len(), SHARED_EVERY);
    assert_eq!(queues.own_len(0), before - SHARED_EVERY + 1, "the last look took one of the two along");
    assert_eq!(wakes.0.load(SeqCst), 1, "the worker that sleeps was not told");
    assert_eq!(queues.counts(), (1, 2), "and counts as awake and searching from then on");
}
