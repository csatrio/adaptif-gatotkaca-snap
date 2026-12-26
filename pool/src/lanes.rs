//! A queue of many producers, each with a lane of its own. Lock-free: no mutex on any path.
//!
//! [`JobQueue`] is what a pool of threads needs from a queue: producers each push to their own lane, any worker takes one job from
//! any lane. [`RingQueue`] implements it with one ring ([`crate::ring`]) per producer, as `adaptif-gatotkaca-threadpool` has it
//! (`src/blocking/queue.rs`):
//!
//! - Workers steal **one** job. (Taking a batch would leave jobs stuck behind a worker that blocks in `fsync`.)
//! - The lane table grows in chunks (the `k`-th holds `FIRST_CHUNK << k` lanes), allocated on
//!   demand and never freed while the queue lives: each producer gets its own ring, and a lane
//!   released by its producer is reused by the next one that registers. Workers scan the table
//!   without memory reclamation.

use std::{
    ptr,
    sync::atomic::Ordering::{AcqRel, Acquire, Relaxed, Release},
};

pub use crate::ring::Pop;
use crate::{
    ring::Ring,
    sync::{AtomicPtr, AtomicUsize, Backoff},
};

/// The queue a pool runs on. Producers push to their own lane; workers take one job at a time
/// from any lane.
#[allow(clippy::len_without_is_empty, reason = "a pool asks `has_work`, which stops at the first job")]
pub trait JobQueue<J>: Send + Sync + 'static {
    /// A producer's lane. Used by one thread at a time.
    type Lane: Send;

    /// Jobs a worker took; it runs them in order. Dropping it with jobs left must not lose them.
    type Batch<'a>: Iterator<Item = J>
    where
        Self: 'a;

    /// A lane for a new producer.
    fn register(&self) -> Self::Lane;

    /// Push `job` to `lane`. The pool follows every push with a `SeqCst` fence and a load of its
    /// state; the push (a store or read-modify-write, `Release` at least) must be visible to
    /// `has_work`/`pop` on a thread that fences after that one.
    ///
    /// # Safety
    /// Only one thread at a time pushes to (or drains) `lane`, and `lane` is one of this queue.
    unsafe fn push(&self, lane: &Self::Lane, job: J);

    /// The producer is gone. Its queued jobs stay and are still taken.
    fn release(&self, lane: &Self::Lane);

    /// Take work, scanning lanes from the `start`-th.
    fn pop(&self, start: usize) -> Pop<Self::Batch<'_>>;

    /// Whether any lane holds a job a worker would find with `pop` right away.
    fn has_work(&self) -> bool;

    /// Take every job of `lane` (the producer cancelling what it pushed after shutdown).
    ///
    /// # Safety
    /// As for [`push`](Self::push).
    unsafe fn drain_lane<F: FnMut(J)>(&self, lane: &Self::Lane, f: F);

    /// Take every queued job (shutdown).
    fn drain_all<F: FnMut(J)>(&self, f: F);

    /// Jobs queued (approximate while producers and workers run).
    fn len(&self) -> usize;
}

/// A producer's lane: a ring of the table, alive as long as the queue.
pub struct RingLane<J>(*const Ring<J>);

// SAFETY: the pointer is a ring of the table, alive as long as the queue; one thread at a time
// uses a lane.
unsafe impl<J: Send> Send for RingLane<J> {}

impl<J> RingLane<J> {
    /// The lane's ring.
    ///
    /// # Safety
    /// The queue that made the lane is alive (rings live until it drops).
    unsafe fn ring(&self) -> &Ring<J> {
        // SAFETY: the caller's contract; the pointer is from `Box::into_raw` in `register`.
        unsafe { &*self.0 }
    }
}

/// Lanes in the table's first chunk; chunk `k` holds `FIRST_CHUNK << k`.
pub const FIRST_CHUNK: usize = 8;
/// Chunks: enough for `FIRST_CHUNK * (2^CHUNKS - 1)` lanes.
const CHUNKS: usize = 32;

/// The chunk of lane `i`, and its offset there.
#[inline]
pub fn locate(i: usize) -> (usize, usize) {
    let x = i / FIRST_CHUNK + 1;
    let k = (usize::BITS - 1 - x.leading_zeros()) as usize;
    (k, i - FIRST_CHUNK * ((1 << k) - 1))
}

type Lane<J> = AtomicPtr<Ring<J>>;

/// A growing table of rings, one for each producer.
pub struct RingQueue<J> {
    /// Chunk `k`: `FIRST_CHUNK << k` lanes (null until registered), the thin pointer of a
    /// `Box<[Lane<J>]>`; null until a lane in it is reserved.
    chunks: [AtomicPtr<Lane<J>>; CHUNKS],
    /// Lanes reserved so far. Workers scan below it; a lane being installed is still null.
    reserved: AtomicUsize,
    /// Initial capacity of a new ring.
    capacity: usize,
}

// SAFETY: the table holds rings, which are `Send` for jobs that are (`Ring`), behind pointers it owns alone.
unsafe impl<J: Send> Send for RingQueue<J> {}
// SAFETY: every shared access is an atomic of the table or an operation of a ring, which is `Sync` for jobs that are `Send`.
unsafe impl<J: Send> Sync for RingQueue<J> {}

impl<J> RingQueue<J> {
    /// Rings of `capacity` jobs at first, one per producer, allocated as producers register.
    pub fn new(capacity: usize) -> Self {
        Self { chunks: [(); CHUNKS].map(|()| AtomicPtr::new(ptr::null_mut())), reserved: AtomicUsize::new(0), capacity }
    }

    /// Lanes made so far (released ones included).
    pub fn lanes(&self) -> usize {
        self.reserved.load(Acquire)
    }

    /// Lane `i`'s slot in the table, if its chunk exists.
    #[inline]
    fn lane(&self, i: usize) -> Option<&Lane<J>> {
        let (k, offset) = locate(i);
        let chunk = self.chunks[k].load(Acquire);
        // SAFETY: a non-null chunk is a live `Box<[Lane<J>]>` of `FIRST_CHUNK << k` lanes (freed
        // only when the queue drops), and `offset` is below that.
        (!chunk.is_null()).then(|| unsafe { &*chunk.add(offset) })
    }

    #[inline]
    fn ring(&self, i: usize) -> Option<&Ring<J>> {
        let p = self.lane(i)?.load(Acquire);
        // SAFETY: installed rings live until the queue drops.
        unsafe { p.as_ref() }
    }

    /// Chunk `k`, allocated if no registrant did yet.
    fn chunk(&self, k: usize) -> *mut Lane<J> {
        let current = self.chunks[k].load(Acquire);
        if !current.is_null() {
            return current;
        }
        let lanes: Box<[Lane<J>]> = (0..FIRST_CHUNK << k).map(|_| AtomicPtr::new(ptr::null_mut())).collect();
        let new = Box::into_raw(lanes).cast::<Lane<J>>();
        match self.chunks[k].compare_exchange(ptr::null_mut(), new, AcqRel, Acquire) {
            Ok(_) => new,
            Err(winner) => {
                // SAFETY: ours, from `Box::into_raw` just above, never shared.
                drop(unsafe { Box::from_raw(ptr::slice_from_raw_parts_mut(new, FIRST_CHUNK << k)) });
                winner
            }
        }
    }
}

impl<J: Send + 'static> JobQueue<J> for RingQueue<J> {
    type Lane = RingLane<J>;
    type Batch<'a> = std::iter::Once<J>;

    fn register(&self) -> RingLane<J> {
        // Reuse a released lane first. Acquire: its last producer's writes happen before ours.
        let n = self.reserved.load(Acquire);
        for i in 0..n {
            if let Some(ring) = self.ring(i)
                && ring.in_use.compare_exchange(false, true, Acquire, Relaxed).is_ok()
            {
                return RingLane(ring);
            }
        }
        // A new lane. Workers learn of it through the pool's fence after our first push.
        let i = self.reserved.fetch_add(1, Relaxed);
        let (k, offset) = locate(i);
        assert!(k < CHUNKS, "too many threads spawning on one pool");
        let ring = Box::into_raw(Box::new(Ring::new(self.capacity)));
        // SAFETY: the chunk lives as long as the queue, and lane `i` was reserved by us alone.
        unsafe { (*self.chunk(k).add(offset)).store(ring, Release) };
        RingLane(ring)
    }

    #[inline]
    unsafe fn push(&self, lane: &RingLane<J>, job: J) {
        // SAFETY: the ring lives as long as `self`; the caller is the lane's only producer.
        unsafe { lane.ring().push(job) }
    }

    fn release(&self, lane: &RingLane<J>) {
        // SAFETY: the ring lives as long as `self`.
        // `Release`: the next producer of this ring sees our `tail` and slot array.
        unsafe { lane.ring() }.in_use.store(false, Release);
    }

    fn pop(&self, start: usize) -> Pop<std::iter::Once<J>> {
        let n = self.reserved.load(Acquire);
        let mut busy = false;
        for i in 0..n {
            let Some(ring) = self.ring((start.wrapping_add(i)) % n) else {
                continue;
            };
            match ring.steal() {
                Pop::Taken(job) => return Pop::Taken(std::iter::once(job)),
                Pop::Busy => busy = true,
                Pop::Empty => {}
            }
        }
        if busy { Pop::Busy } else { Pop::Empty }
    }

    fn has_work(&self) -> bool {
        let n = self.reserved.load(Acquire);
        (0..n).any(|i| self.ring(i).is_some_and(|r| r.len() != 0))
    }

    unsafe fn drain_lane<F: FnMut(J)>(&self, lane: &RingLane<J>, mut f: F) {
        // SAFETY: the ring lives as long as `self`.
        let ring = unsafe { lane.ring() };
        let backoff = Backoff::new();
        loop {
            match ring.steal() {
                Pop::Taken(job) => f(job),
                Pop::Busy => backoff.snooze(),
                Pop::Empty => break,
            }
        }
    }

    fn drain_all<F: FnMut(J)>(&self, mut f: F) {
        let backoff = Backoff::new();
        loop {
            match self.pop(0) {
                Pop::Taken(batch) => batch.for_each(&mut f),
                Pop::Busy => backoff.snooze(),
                Pop::Empty => break,
            }
        }
    }

    fn len(&self) -> usize {
        let n = self.reserved.load(Acquire);
        (0..n).filter_map(|i| self.ring(i)).map(Ring::len).sum()
    }
}

impl<J> Drop for RingQueue<J> {
    fn drop(&mut self) {
        for (k, chunk) in self.chunks.iter().enumerate() {
            let chunk = chunk.load(Acquire);
            if chunk.is_null() {
                continue;
            }
            // SAFETY: installed by `chunk` from a `Box<[Lane<J>]>` of `FIRST_CHUNK << k` lanes,
            // freed once, here; `&mut self` excludes every other access.
            let lanes = unsafe { Box::from_raw(ptr::slice_from_raw_parts_mut(chunk, FIRST_CHUNK << k)) };
            for lane in lanes.iter() {
                let ring = lane.load(Acquire);
                if !ring.is_null() {
                    // SAFETY: installed by `register` with `Box::into_raw`, freed once, here.
                    drop(unsafe { Box::from_raw(ring) });
                }
            }
        }
    }
}
