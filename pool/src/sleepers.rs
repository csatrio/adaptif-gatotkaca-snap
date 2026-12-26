//! Which workers of a fixed set sleep, which search, and whom a new job wakes: the wake protocol of [`crate::blocking`] (tokio's,
//! `multi_thread/{idle,worker}.rs`), without the threads and without the queue. A scheduler with its own threads and its own queues
//! keeps one, tells it what its workers do, and wakes the worker it names.
//!
//! The words are those of the blocking pool: the state word of [`crate::idle`] (`live` is the number of workers, for good) and a
//! [`Bitmap`] of the workers that sleep and that nobody has woken yet.
//!
//! - **A producer** queues its job and calls [`notify_one`](Sleepers::notify_one): a `SeqCst` fence and a relaxed load of the word.
//!   Only if nobody searches and somebody sleeps does it write: it counts one more worker as unparked and searching, takes the
//!   lowest sleeping bit, and gives back that worker's index for the caller to wake.
//! - **A worker with nothing to do** becomes a searcher ([`try_start_searching`](Sleepers::try_start_searching): at most half of
//!   those that are awake), looks, and sleeps ([`sleep`](Sleepers::sleep)): it sets its bit, then leaves the unparked count, and
//!   the searching count if it was in it. If nobody searches after that, it fences and asks the caller whether a job is queued: a
//!   producer that relied on a searcher woke nobody. If there is one, a worker is woken for it, which may be this one.
//! - **A searcher that finds a job** leaves the searching count ([`stop_searching`](Sleepers::stop_searching)); the last one fences
//!   and asks the same question, and wakes the next worker if more is queued.
//! - **A worker that wakes** asks [`wake_up`](Sleepers::wake_up) what it is. If its bit is gone a producer claimed it, and counted it
//!   as unparked and searching already. If the bit is there it woke for a reason of its own (an event it saw itself, a shutdown): it
//!   counts itself as unparked first, which it may only while a sleeper is left to count, and clears its bit after. Should a
//!   producer claim the bit in between, the worker gives its own count back and is the searcher that the producer counted. While
//!   no sleeper is left to count although its bit is set, a producer's wake is on its way to that bit: the worker waits for it.
//!
//! Both sides change their part, fence, and look at the other's: whichever fence comes first, the load after the other one sees the
//! write before the first. Either the producer sees that nobody searches (and wakes a worker), or the worker's question sees the job.
//!
//! The invariant, as in the blocking pool: set bits >= workers counted as sleeping (`live - unparked`) + wakes counted and not yet
//! claimed. A worker sets its bit before it leaves the count, and takes one sleeper out of the count before it clears its bit, so a
//! producer that counted a wake always finds a bit, and looks until it has one.

use std::sync::atomic::Ordering::{Relaxed, SeqCst};

use crate::{
    bitmap::Bitmap,
    idle::{LIVE_ONE, MAX_THREADS, SEARCH_ONE, State, UNPARK_ONE},
    sync::{AtomicU64, Backoff, CachePadded, fence},
};

/// Most workers a [`Sleepers`] counts.
pub const MAX_WORKERS: usize = MAX_THREADS;

/// The sleeping and the searching workers of a fixed set, numbered from 0 (module docs).
pub struct Sleepers {
    state: CachePadded<AtomicU64>,
    /// Workers that sleep and that nobody has claimed.
    sleeping: Bitmap,
}

impl Sleepers {
    /// For `workers` workers, all awake and none searching.
    ///
    /// # Panics
    /// With more than [`MAX_WORKERS`].
    pub fn new(workers: usize) -> Self {
        assert!(workers <= MAX_WORKERS, "at most {MAX_WORKERS} workers");
        Self { state: CachePadded::new(AtomicU64::new(workers as u64 * (LIVE_ONE + UNPARK_ONE))), sleeping: Bitmap::new(workers) }
    }

    /// The state word: how many workers are awake, and how many of them search.
    #[inline]
    pub fn state(&self) -> State {
        State(self.state.load(SeqCst))
    }

    /// After a job was queued: the worker to wake for it, if one sleeps and none searches. It is counted as awake and searching
    /// from now on; the caller wakes it.
    #[inline]
    pub fn notify_one(&self) -> Option<usize> {
        fence(SeqCst);
        if State(self.state.load(Relaxed)).should_wake() { self.claim_sleeper() } else { None }
    }

    #[cold]
    fn claim_sleeper(&self) -> Option<usize> {
        // Count the wake first. The CAS looks again: another producer may have woken one already.
        let mut cur = self.state.load(SeqCst);
        loop {
            if !State(cur).should_wake() {
                return None;
            }
            match self.state.compare_exchange_weak(cur, cur + UNPARK_ONE + SEARCH_ONE, SeqCst, SeqCst) {
                Ok(_) => break,
                Err(actual) => cur = actual,
            }
        }
        // A bit is there for this wake (module docs); a pass may miss one that is being set, so look until found.
        let backoff = Backoff::new();
        loop {
            if let Some(worker) = self.sleeping.take_lowest() {
                return Some(worker);
            }
            backoff.snooze();
        }
    }

    /// A worker that found nothing in its own queues wants to look into those of the others. `false`: enough workers search.
    pub fn try_start_searching(&self) -> bool {
        let state = self.state();
        if 2 * state.searching() >= state.unparked() {
            return false;
        }
        self.state.fetch_add(SEARCH_ONE, SeqCst);
        true
    }

    /// A searcher found a job. If it was the last one that searched and `has_work` says more is queued, the worker to wake for
    /// that, as from [`notify_one`](Self::notify_one).
    pub fn stop_searching(&self, has_work: impl FnOnce() -> bool) -> Option<usize> {
        let prev = State(self.state.fetch_sub(SEARCH_ONE, SeqCst));
        if prev.searching() == 1 { self.wake_for_work(has_work) } else { None }
    }

    /// `worker` found nothing and goes to sleep; `searching` if it was counted as a searcher. If nobody searches after that and
    /// `has_work` says a job is queued, the worker to wake for it, as from [`notify_one`](Self::notify_one); it may be `worker`
    /// itself. The worker then waits, and asks [`wake_up`](Self::wake_up) when it is done waiting.
    pub fn sleep(&self, worker: usize, searching: bool, has_work: impl FnOnce() -> bool) -> Option<usize> {
        // Claimable first, then counted as sleeping (module docs, the invariant).
        self.sleeping.set(worker);
        let dec = UNPARK_ONE + if searching { SEARCH_ONE } else { 0 };
        let prev = State(self.state.fetch_sub(dec, SeqCst));
        // A job queued while a worker searched woke nobody, and the last searcher, if it found a job, could not wake this
        // worker: it was not counted as sleeping yet. So it asks, whether it searched or not.
        if State(prev.0 - dec).searching() == 0 { self.wake_for_work(has_work) } else { None }
    }

    /// The question after this thread changed the word: the fence pairs with the producer's in [`notify_one`](Self::notify_one).
    fn wake_for_work(&self, has_work: impl FnOnce() -> bool) -> Option<usize> {
        fence(SeqCst);
        if has_work() { self.notify_one() } else { None }
    }

    /// Whether a producer has claimed `worker`, which sleeps: it is counted as awake and searching, and should get up.
    #[inline]
    pub fn is_notified(&self, worker: usize) -> bool {
        !self.sleeping.is_set(worker)
    }

    /// `worker`, which slept, gets up. `true` if a producer claimed it: it is counted as a searcher. `false` if it woke for a
    /// reason of its own: it is counted as awake, and does not search.
    pub fn wake_up(&self, worker: usize) -> bool {
        let backoff = Backoff::new();
        let mut cur = self.state.load(SeqCst);
        loop {
            if self.is_notified(worker) {
                return true;
            }
            // Counted first, the bit after, and counted only while a sleeper is left to count (module docs, the invariant).
            // If none is, a producer has counted a wake that only this bit can serve, or another worker is in the middle of
            // this same step: either is over in a few instructions.
            let state = State(cur);
            if state.unparked() >= state.live() {
                backoff.snooze();
                cur = self.state.load(SeqCst);
                continue;
            }
            match self.state.compare_exchange_weak(cur, cur + UNPARK_ONE, SeqCst, SeqCst) {
                Ok(_) => break,
                Err(actual) => cur = actual,
            }
        }
        if self.sleeping.clear(worker) {
            return false;
        }
        // Claimed in between: the producer's count is this worker's, and its own goes back.
        self.state.fetch_sub(UNPARK_ONE, SeqCst);
        true
    }
}
