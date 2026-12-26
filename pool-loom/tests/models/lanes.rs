//! The lane table's single-job steal against the producer (from `adaptif-gatotkaca-threadpool`).

use snap_pool_loom::{
    lanes::{JobQueue, Pop, RingQueue},
    sync::{Arc, thread},
};

use crate::model;

/// Take every job left, once no steal or growth can be in flight (all other threads joined).
fn drain_after_join(q: &RingQueue<usize>) -> Vec<usize> {
    let mut rest = Vec::new();
    loop {
        match q.pop(0).map(|mut b| b.next().unwrap()) {
            Pop::Taken(j) => rest.push(j),
            Pop::Busy => panic!("a lane is busy with no other thread left"),
            Pop::Empty => return rest,
        }
    }
}

/// Two stealers race the producer, whose third push grows the ring (2 slots): every job is
/// taken exactly once, and a stealer sees a lane's jobs in order. A stealer takes jobs until it
/// finds none, or another thread busy (claim or growth in flight) and stops.
#[test]
fn ring_steal_once() {
    model(|| {
        let q = Arc::new(RingQueue::<usize>::new(2));
        let lane = q.register();
        let stealers: Vec<_> = (0..2)
            .map(|_| {
                let q = q.clone();
                thread::spawn(move || {
                    let mut got = Vec::new();
                    while let Pop::Taken(j) = q.pop(0).map(|mut b| b.next().unwrap()) {
                        got.push(j);
                    }
                    assert!(got.windows(2).all(|w| w[0] < w[1]), "{got:?}");
                    got
                })
            })
            .collect();
        for j in 0..3 {
            // SAFETY: the model's thread is the lane's only producer.
            unsafe { q.push(&lane, j) };
        }
        let mut all: Vec<usize> = stealers.into_iter().flat_map(|s| s.join().unwrap()).collect();
        all.extend(drain_after_join(&q));
        all.sort_unstable();
        assert_eq!(all, [0, 1, 2]);
    });
}

/// The producer grows a full ring (2 slots, a third push) while a stealer makes one attempt: no
/// job is lost, duplicated or read from a freed slot array, and the lane stays FIFO.
#[test]
fn ring_grow_races_steal() {
    model(|| {
        let q = Arc::new(RingQueue::<usize>::new(2));
        let lane = q.register();
        // SAFETY: the model's thread is the lane's only producer.
        unsafe {
            q.push(&lane, 0);
            q.push(&lane, 1);
        }
        let stealer = {
            let q = q.clone();
            thread::spawn(move || match q.pop(0).map(|mut b| b.next().unwrap()) {
                Pop::Taken(j) => Some(j),
                // The producer is growing the ring.
                Pop::Busy => None,
                Pop::Empty => panic!("two jobs were queued before the stealer started"),
            })
        };
        // Full unless the stealer already took one: this push may grow the ring.
        // SAFETY: as above.
        unsafe { q.push(&lane, 2) };
        let mut all: Vec<usize> = stealer.join().unwrap().into_iter().collect();
        all.extend(drain_after_join(&q));
        assert_eq!(all, [0, 1, 2], "each job once, in the lane's order");
    });
}
