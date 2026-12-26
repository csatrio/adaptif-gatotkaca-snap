//! The handshake between a producer and the last searcher, reduced to its core (from `adaptif-gatotkaca-threadpool`).

use std::sync::atomic::Ordering::{self, Acquire, Relaxed, Release, SeqCst};

use snap_pool_loom::sync::{Arc, AtomicU64, AtomicUsize, fence, thread};

use crate::model;

/// The last searcher leaves the searching count with a `SeqCst` read-modify-write and fences, a producer publishes a job, fences and
/// loads the count relaxed. Either the producer sees nobody searching (and wakes a worker) or the worker sees the job.
fn handshake(producer_fence: Ordering, worker_fence: Ordering) {
    model(move || {
        let searching = Arc::new(AtomicU64::new(1));
        let job = Arc::new(AtomicUsize::new(0));
        let producer = {
            let (searching, job) = (searching.clone(), job.clone());
            thread::spawn(move || {
                job.store(1, Release);
                fence(producer_fence);
                searching.load(Relaxed) == 0
            })
        };
        searching.fetch_sub(1, SeqCst);
        fence(worker_fence);
        let worker_saw_job = job.load(Acquire) == 1;
        let producer_wakes = producer.join().unwrap();
        assert!(producer_wakes || worker_saw_job, "job left to a searcher that is gone");
    });
}

#[test]
fn fence_handshake() {
    handshake(SeqCst, SeqCst);
}

/// The model catches a weaker producer fence (the job can be stranded).
#[test]
#[should_panic(expected = "job left to a searcher that is gone")]
fn fence_handshake_fails_with_acquire_producer_fence() {
    handshake(Acquire, SeqCst);
}

/// The model catches a worker that relies on its `SeqCst` read-modify-write alone.
#[test]
#[should_panic(expected = "job left to a searcher that is gone")]
fn fence_handshake_fails_with_acquire_worker_fence() {
    handshake(SeqCst, Acquire);
}
