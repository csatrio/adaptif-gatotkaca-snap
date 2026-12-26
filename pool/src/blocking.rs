//! The blocking pool: worker threads over a [`JobQueue`], woken with tokio's searching protocol
//! (see [`crate::idle`]), growing on demand up to `max_threads` and shrinking after `keep_alive`.
//!
//! Wake protocol (tokio's, `multi_thread/{idle,worker}.rs`):
//! - A producer pushes, then issues a `SeqCst` fence and loads the state (relaxed). If nobody
//!   searches and someone sleeps, it wakes a sleeper (see "Sleepers"), counting it as unparked
//!   and searching. The producer writes nothing shared beyond its own lane unless it wakes someone,
//!   so producers on different threads do not bounce the state word's cache line between them.
//!   (A producer is one thread's lane: see [`Producer`], and the thread-local table of [`crate::handle`].)
//! - A worker with nothing to do becomes a searcher (at most about half the workers search),
//!   scans, and parks: it becomes claimable, then leaves the unparked (and searching) count. A
//!   worker that parks while nobody searches (the last searcher, or one that did not become a
//!   searcher) re-checks the queue and wakes a worker if a job slipped in. A searcher that finds a
//!   job leaves the searching count; if it was the last one and more jobs are queued, it wakes the
//!   next worker.
//! - Both sides order themselves with `SeqCst` fences: the worker changes the state word with a
//!   read-modify-write, then fences before it looks at the queue again (`has_work_after_fence`).
//!   Whichever fence comes first, the load after the other one sees the write before the first:
//!   either the producer sees one fewer searcher or unparked worker (and wakes one), or the
//!   worker's re-check sees the job. Every change that takes the searching count to 0 is
//!   followed by such a re-check (parking, finding work, a failed thread start), so a job a
//!   producer left to the searchers is never stranded. The last searcher's wake finds nobody if
//!   the other workers are still on their way to park (not yet counted as sleeping): so each of
//!   them re-checks too, after it left the unparked count while nobody searches (since
//!   2026-12-09; the `parking_non_searcher_sees_the_job_left_behind` model).
//!
//! Sleepers, without a lock. Each worker owns a slot of a fixed table of `max_threads` (claimed
//! in the `used` bitmap, so `max_threads` also caps the workers); a parked worker that can be
//! woken has its bit set in the `sleeping` bitmap. Invariant: set sleeping bits >= workers counted
//! as sleeping (`live - unparked`) + wakes counted but not yet delivered. So:
//! - A parking worker sets its bit, then leaves the unparked count (`SeqCst` read-modify-writes).
//!   A waker may claim the bit in between; the worker then finds itself notified, and the counts
//!   still agree (the waker added the unparked count the worker removed).
//! - A waker first counts the wake on the state word (a CAS, only if nobody searches and someone
//!   sleeps), then clears the lowest sleeping bit (passes over the bitmap until one is found: the
//!   invariant says one is there), copies that slot's unparker, sets `notified` and unparks. The
//!   worker leaves the pool only after it was notified, or after clearing its own bit, so a slot is
//!   never reused while a waker reads it. The lowest bit is chosen so that the same workers keep
//!   being reused and the others time out.
//! - A worker idle for `keep_alive` leaves the live count with a CAS (only above `core_threads`
//!   and with another sleeper counted), then clears its own bit. If a waker cleared it first, the
//!   worker was woken after all: it takes its live count back and waits for the notification.
//!   (`live` may pass `max_threads` by that count if a worker was reserved meanwhile; that one
//!   finds no slot, sees it, and gives up: the `used` bitmap caps the workers.)
//!
//! Threads, without a lock: each slot keeps the `JoinHandle`s of its occupants, guarded by a
//! state word (empty, busy, ready). The spawner owns the cell (busy) from before the thread starts
//! until the handle is stored; `shutdown` joins every handle once `live` is 0, waiting out a busy
//! cell. (The new worker's live count keeps `live > 0` until that thread leaves, so `shutdown`
//! never finds the cell empty while the thread runs.)
//! A worker frees its slot when it has left the counts, as the last thing it does: so the handle
//! of one that exits on keep-alive stays in the cell, to be joined by `shutdown`, until the
//! slot's next spawner finds that thread finished and drops it. The thread waiting in `shutdown` is registered in an `AtomicPtr`; a
//! second caller polls. The last worker to leave takes the registration, so the waiter registers
//! again whenever it finds a worker live after all (see "Shutdown", the keep-alive leaver).
//!
//! Growth: a searcher that finds a job while no worker sleeps starts one more. It counts the new
//! worker (live, unparked, searching) in the read-modify-write that takes itself out of the
//! searching count, then claims a slot and starts the thread. So while the pool is below
//! `max_threads`, a producer always finds a sleeper or a searcher, and threads are started by
//! workers, not on a producer's thread. Two things can be in the way (since 2026-12-09):
//! - Every slot is taken, by a worker that left the live count on keep-alive and has not freed
//!   its slot yet. That takes a few instructions, so the starting worker waits for it.
//! - The system refuses the thread. The counts are given back, the error is not reported, and
//!   the pool lacks its spare worker: the state shows it (nobody searches, nobody sleeps, below
//!   `max_threads`: `State::lacks_spare`). Whoever sees that next tries again: a producer after
//!   its push (the one case where a thread is started on a producer's thread), or a worker that
//!   takes a job. Until one succeeds, queued jobs wait for a running one to end.
//!
//! Shrinking: a worker
//! that slept `keep_alive` exits if the pool is above `core_threads` and another worker sleeps. One
//! that may not exit asks again after another `keep_alive` (at least `KEEP_ALIVE_RETRY_MIN`).
//!
//! Shutdown: the shutdown bit lives in the state word, so the producer's load after a push also
//! tells it the pool is shutting down. `begin_shutdown` sets it, then clears every sleeping bit
//! and notifies those workers. A worker that parks meanwhile learns of the shutdown from its own
//! decrement of the unparked count (it returns the old state): it then takes its bit back, or, if
//! the sweep (or a waker) took it, waits for the notification. Workers wake, fence, drain every lane (running mandatory
//! jobs, dropping the others) and exit: a push whose producer did not see the bit fenced before
//! the bit was set, so the drain after the worker's fence finds the job. What is still queued after
//! a worker's drain was pushed by a producer that saw the bit, and is cancelled:
//! - The last one to leave the live count (its read-modify-write takes `live` to 0) fences and
//!   cancels every job left. A producer whose load still saw `live > 0` fenced before that
//!   read-modify-write, so this drain finds its job.
//! - A producer that sees the bit and `live == 0` cancels its own lane: nobody else will. (`live`
//!   never rises again once the bit is set.)
//!
//! A producer that sees the bit while workers live does not drain its lane itself: the lane may
//! hold mandatory jobs it queued before the shutdown, which the workers run. (A worker leaving on
//! keep-alive just as the shutdown begins may take its live count back after `live` reached 0; it
//! then drains and leaves again, as the last one, and wakes the thread in `shutdown` again: the
//! `shutdown_waits_for_a_late_leaver` model.)
//!
//! Copied from `src/blocking/pool.rs` of `adaptif-gatotkaca-threadpool`. What differs (`pool/AGENTS.md` has the table): the pool is
//! shared through an `Arc`, not the source's own counter; there is no count of handles (whoever owns the pool shuts it down:
//! [`crate::handle`]); and the spin before a park, the stack size and the thread hooks are left out. The protocol above is the
//! source's, line by line.

use std::{
    io,
    marker::PhantomData,
    panic::{AssertUnwindSafe, catch_unwind},
    ptr,
    sync::atomic::Ordering::{AcqRel, Acquire, Relaxed, Release, SeqCst},
    time::{Duration, Instant},
};

use crate::{
    bitmap::Bitmap,
    idle::{LIVE_ONE, SEARCH_ONE, SHUTDOWN, State, UNPARK_ONE},
    lanes::{JobQueue, Pop},
    slots::Slot,
    sync::{
        Arc, AtomicPtr, AtomicU64, AtomicUsize, Backoff, CachePadded, HAS_CLOCK, Parker, Unparker, fence, set_worker_pool, thread,
        worker_pool,
    },
};

/// A unit of work the pool runs. Dropping it without running it cancels it.
pub trait Job: Send + 'static {
    /// Do the work.
    fn run(self);
    /// Run even when it is still queued at shutdown.
    fn is_mandatory(&self) -> bool;
}

/// What a pool is started with.
#[derive(Debug, Clone)]
pub struct Config {
    /// Threads started at once and kept when idle.
    pub core_threads: usize,
    /// Most threads, at most [`MAX_THREADS`](crate::idle::MAX_THREADS).
    pub max_threads: usize,
    /// How long a thread beyond `core_threads` stays idle before it exits. `None`: workers never time out.
    pub keep_alive: Option<Duration>,
    /// Threads are named `<thread_name>-<n>`.
    pub thread_name: String,
}

/// The pool: its state word, its queue and its workers' slots. Shared by its owner, its workers and every producer.
pub struct Shared<J, Q> {
    state: CachePadded<AtomicU64>,
    queue: Q,
    /// One per possible worker (`max_threads`).
    slots: Box<[Slot]>,
    /// Slots occupied by a worker.
    used: Bitmap,
    /// Parked workers a waker may claim (module docs, "Sleepers").
    sleeping: Bitmap,
    /// Number for the next worker thread's name.
    next_name: AtomicUsize,
    /// The thread waiting in `shutdown` for the last worker to leave: from `Arc::into_raw`.
    waiter: AtomicPtr<Unparker>,
    config: Config,
    /// For the tests: how many of the next thread starts fail, as if the system refused them. Not loom's: no model sets it.
    refused_starts: std::sync::atomic::AtomicUsize,
    _job: PhantomData<fn(J)>,
}

/// The least time between two attempts of an idle worker to leave on keep-alive. A worker that
/// may not leave asks again after `keep_alive`; with a zero (or tiny) one that would be a busy loop.
const KEEP_ALIVE_RETRY_MIN: Duration = Duration::from_millis(10);

enum Parked {
    Woken,
    Shutdown,
    Exit,
}

struct Worker {
    searching: bool,
    rng: u32,
}

impl Worker {
    /// xorshift: where a scan starts, so workers spread over the lanes.
    #[inline]
    fn next_start(&mut self) -> usize {
        let mut x = self.rng;
        x ^= x << 13;
        x ^= x >> 17;
        x ^= x << 5;
        self.rng = x;
        x as usize
    }
}

/// Run `f`, and keep its panic from the worker: the pool counts the worker, and producers rely
/// on it to take their jobs. The panic hook has already reported it.
fn guarded(f: impl FnOnce()) {
    if let Err(payload) = catch_unwind(AssertUnwindSafe(f)) {
        // The payload's own `Drop` may panic as well. What that second panic carries is not
        // dropped at all: a leak ends the chain.
        if let Err(second) = catch_unwind(AssertUnwindSafe(move || drop(payload))) {
            std::mem::forget(second);
        }
    }
}

impl<J: Job, Q: JobQueue<J>> Shared<J, Q> {
    /// Start a pool with `core_threads` workers (at least one). The caller keeps `max_threads` within
    /// [`MAX_THREADS`](crate::idle::MAX_THREADS), and `core_threads` within `max_threads`.
    ///
    /// # Errors
    /// If a thread cannot be started, or the thread name contains a NUL byte.
    pub fn start(queue: Q, config: Config) -> io::Result<Arc<Self>> {
        // `thread::Builder::spawn` panics on such a name; a worker starting another one must not.
        if config.thread_name.contains('\0') {
            return Err(io::Error::new(io::ErrorKind::InvalidInput, "the thread name contains a NUL byte"));
        }
        let core = config.core_threads.max(1);
        let shared = Arc::new(Shared {
            state: CachePadded::new(AtomicU64::new(0)),
            queue,
            slots: (0..config.max_threads).map(|_| Slot::new()).collect(),
            used: Bitmap::new(config.max_threads),
            sleeping: Bitmap::new(config.max_threads),
            next_name: AtomicUsize::new(0),
            waiter: AtomicPtr::new(ptr::null_mut()),
            config,
            refused_starts: std::sync::atomic::AtomicUsize::new(0),
            _job: PhantomData,
        });
        for _ in 0..core {
            if shared.reserve_worker(|_| true)
                && let Err(e) = Self::start_reserved(&shared)
            {
                shared.begin_shutdown();
                return Err(e);
            }
        }
        Ok(shared)
    }

    #[inline]
    fn state(&self) -> State {
        State(self.state.load(SeqCst))
    }

    // ===== producer side =====

    /// The state as a producer sees it right after publishing work: a `SeqCst` fence, then a
    /// relaxed load. Pairs with the fence in [`has_work_after_fence`](Self::has_work_after_fence)
    /// (and before the shutdown drain): see the module docs.
    #[inline]
    fn state_after_publish(&self) -> State {
        fence(SeqCst);
        State(self.state.load(Relaxed))
    }

    /// After a push to `lane`: wake a worker if needed, or, once every worker has left a shut-down
    /// pool, cancel the lane (see the module docs, "Shutdown").
    #[inline]
    fn after_push(this: &Arc<Self>, lane: &Q::Lane) {
        let state = this.state_after_publish();
        if state.is_shutdown() {
            // While a worker is live, the last one to leave cancels the job (and the workers'
            // drain still runs the mandatory jobs this lane queued before the shutdown).
            if state.live() == 0 {
                // SAFETY: called by the lane's producer, from `Producer::schedule`.
                unsafe { this.queue.drain_lane(lane, drop_job) };
            }
        } else if state.should_wake() {
            this.wake_sleeper();
        } else if state.lacks_spare() && state.live() < this.config.max_threads {
            // Only after a thread start failed (module docs, "Growth"): nobody would take the job.
            Self::start_spare(this);
        }
    }

    /// Wake a worker if nobody searches and someone sleeps.
    fn notify_one(&self) {
        if self.state_after_publish().should_wake() {
            self.wake_sleeper();
        }
    }

    fn wake_sleeper(&self) {
        // Count the wake first: it wakes as an unparked searcher. The CAS re-checks the condition
        // (another producer may have woken one already).
        let mut cur = self.state.load(SeqCst);
        loop {
            if !State(cur).should_wake() {
                return;
            }
            match self.state.compare_exchange_weak(cur, cur + UNPARK_ONE + SEARCH_ONE, SeqCst, SeqCst) {
                Ok(_) => break,
                Err(actual) => cur = actual,
            }
        }
        // A sleeping bit is there for this wake (module docs, "Sleepers"); a pass may miss one
        // that moves, so look until found. At shutdown the sweep takes (and counts) them all.
        let backoff = Backoff::new();
        loop {
            if let Some(i) = self.sleeping.take_lowest() {
                self.notify_slot(i);
                return;
            }
            if self.state().is_shutdown() {
                self.state.fetch_sub(UNPARK_ONE + SEARCH_ONE, SeqCst);
                return;
            }
            backoff.snooze();
        }
    }

    /// Wake the worker of slot `i`, whose sleeping bit this thread cleared.
    fn notify_slot(&self, i: usize) {
        let slot = &self.slots[i];
        // SAFETY: we cleared the occupant's sleeping bit and have not notified it yet.
        let unparker = unsafe { slot.unparker() };
        debug_assert!(unparker.is_some(), "a worker records its unparker before it sleeps");
        // A swap, not a store: every write to the flag is then one read-modify-write chain (the
        // same on hardware; loom orders a plain store against a concurrent swap only partially
        // and would see the worker's earlier `swap(false)` land after it). From here the worker
        // may leave, and its slot be reused: `unparker` is our own copy.
        slot.notified.swap(true, Release);
        if let Some(unparker) = unparker {
            unparker.unpark();
        }
    }

    // ===== worker side =====

    /// A worker's re-check of the queue after it changed the state word (left the searching or
    /// unparked count): the fence pairs with the producer's in
    /// [`state_after_publish`](Self::state_after_publish), so a job whose producer saw the old
    /// state (and woke nobody) is seen here.
    #[inline]
    fn has_work_after_fence(&self) -> bool {
        fence(SeqCst);
        self.queue.has_work()
    }

    // ===== threads =====

    /// Count one more worker as live, unparked and searching (producers rely on it from now on to
    /// find their jobs), if `wanted` of the state, and unless at `max_threads` or shutting down.
    /// The caller then starts its thread with [`start_reserved`](Self::start_reserved).
    fn reserve_worker(&self, wanted: impl Fn(State) -> bool) -> bool {
        let mut cur = self.state.load(SeqCst);
        loop {
            let s = State(cur);
            if s.is_shutdown() || s.live() >= self.config.max_threads || !wanted(s) {
                return false;
            }
            match self.state.compare_exchange_weak(cur, cur + LIVE_ONE + UNPARK_ONE + SEARCH_ONE, SeqCst, SeqCst) {
                Ok(_) => return true,
                Err(actual) => cur = actual,
            }
        }
    }

    /// Start the spare worker the pool lacks since a thread start failed (module docs, "Growth").
    /// Called by a producer after its push, and by a worker that takes a job.
    #[cold]
    fn start_spare(this: &Arc<Self>) {
        if this.reserve_worker(State::lacks_spare) {
            // Refused again: the next push or the next job taken tries once more.
            let _ = Self::start_reserved(this);
        }
    }

    /// Give back the counts of a worker whose thread did not start.
    fn unreserve(&self) {
        let prev = State(self.state.fetch_sub(LIVE_ONE + UNPARK_ONE + SEARCH_ONE, SeqCst));
        // It counted as a searcher: if it was the last, a job may wait for nobody.
        if prev.searching() == 1 && self.has_work_after_fence() {
            self.notify_one();
        }
        // A shutdown may have begun since the count was taken: it may be the last to leave.
        self.left(prev);
    }

    /// Start the thread of a worker already counted ([`reserve_worker`](Self::reserve_worker)).
    /// `Ok(false)`: given up for a shutdown. On every failure the counts are given back.
    fn start_reserved(this: &Arc<Self>) -> io::Result<bool> {
        // A slot. We hold a live count, and `live <= max_threads`, so when every slot is taken one
        // belongs to a worker that left the live count on keep-alive and is about to free it (a
        // few instructions: wait), or that was claimed meanwhile and took its count back (then
        // `live > max_threads`, and it is our worker that goes).
        let backoff = Backoff::new();
        let i = loop {
            if let Some(i) = this.used.claim_clear() {
                break i;
            }
            let s = this.state();
            if s.is_shutdown() || s.live() > this.config.max_threads {
                this.unreserve();
                return Ok(false);
            }
            backoff.snooze();
        };
        let slot = &this.slots[i];
        // Own the handle cell before the thread starts. `shutdown` joins once `live` reaches 0,
        // which our count prevents until the new thread leaves, after it started: so `shutdown`
        // finds the cell busy or ready, never empty (module docs, "Threads").
        if !slot.begin_store() {
            this.used.clear(i);
            this.unreserve();
            return Ok(false);
        }
        let id = this.next_name.fetch_add(1, Relaxed);
        let builder = thread::Builder::new().name(format!("{}-{}", this.config.thread_name, id));
        let refused = {
            let left = &this.refused_starts;
            let mut n = left.load(SeqCst);
            loop {
                if n == 0 {
                    break false;
                }
                match left.compare_exchange(n, n - 1, SeqCst, SeqCst) {
                    Ok(_) => break true,
                    Err(actual) => n = actual,
                }
            }
        };
        let shared = this.clone();
        let started = if refused {
            Err(io::Error::other("thread start refused by the test"))
        } else {
            builder.spawn(move || Self::run_worker(shared, i, id))
        };
        match started {
            Ok(handle) => {
                // SAFETY: after our `begin_store`.
                unsafe { slot.end_store(Some(handle)) };
                Ok(true)
            }
            Err(e) => {
                // SAFETY: after our `begin_store`.
                unsafe { slot.end_store(None) };
                this.used.clear(i);
                this.unreserve();
                Err(e)
            }
        }
    }

    /// For the tests: the queue.
    pub fn queue(&self) -> &Q {
        &self.queue
    }

    /// For the tests: the next `n` thread starts fail.
    pub fn refuse_thread_starts(&self, n: usize) {
        self.refused_starts.store(n, SeqCst);
    }

    /// For the models, which run without keep-alive: the counts of a worker that left the live count on
    /// keep-alive, was claimed meanwhile (module docs, "Shutdown"), takes its live count back and
    /// leaves at the shutdown.
    pub fn model_late_leaver(&self) {
        self.state.fetch_add(LIVE_ONE + UNPARK_ONE, SeqCst);
        self.exit(false);
    }

    /// For the models: one more worker, started idle (as growth starts one). Whether it started.
    pub fn model_start_worker(this: &Arc<Self>) -> bool {
        this.reserve_worker(|_| true) && Self::start_reserved(this).unwrap_or(false)
    }

    fn run_worker(this: Arc<Self>, slot: usize, id: usize) {
        set_worker_pool(std::ptr::from_ref::<Self>(&this).addr());
        // On every way out, a panic included: the slot is free (its last use). A worker being started
        // may wait for it (`start_reserved`). `shutdown` still joins this thread: its handle stays in the slot.
        struct Leave<'a, J: Job, Q: JobQueue<J>>(&'a Shared<J, Q>, usize);
        impl<J: Job, Q: JobQueue<J>> Drop for Leave<'_, J, Q> {
            fn drop(&mut self) {
                self.0.used.clear(self.1);
            }
        }
        let shared = this.clone();
        let _leave = Leave(&shared, slot);
        let parker = Parker::new();
        // SAFETY: we occupy the slot and have not set its sleeping bit yet.
        unsafe { this.slots[slot].set_unparker(parker.unparker()) };
        let mut w = Worker { searching: true, rng: (id as u32).wrapping_mul(0x9e37_79b9) | 1 };
        loop {
            if this.state().is_shutdown() {
                this.drain();
                this.exit(w.searching);
                return;
            }
            if let Some(batch) = this.next_batch(&mut w) {
                Self::run_batch(&this, batch, &mut w);
                continue;
            }
            if !w.searching {
                w.searching = this.try_start_searching();
                if w.searching {
                    // A push between the scan above and now may have relied on us searching.
                    if let Some(batch) = this.next_batch(&mut w) {
                        Self::run_batch(&this, batch, &mut w);
                        continue;
                    }
                }
            }
            match this.park(&parker, slot, &mut w) {
                Parked::Woken | Parked::Shutdown => {}
                // Our counts are already removed; `_leave` frees the slot.
                Parked::Exit => return,
            }
        }
    }

    /// Work from any lane, or `None` when there is none.
    fn next_batch(&self, w: &mut Worker) -> Option<Q::Batch<'_>> {
        let backoff = Backoff::new();
        loop {
            match self.queue.pop(w.next_start()) {
                Pop::Taken(batch) => return Some(batch),
                Pop::Empty => return None,
                // A steal's claim or a ring's growth is in flight: wait for that thread.
                Pop::Busy => backoff.snooze(),
            }
        }
    }

    /// Tokio: at most about half the workers search at once.
    fn try_start_searching(&self) -> bool {
        let s = self.state();
        if 2 * s.searching() >= s.live() {
            return false;
        }
        self.state.fetch_add(SEARCH_ONE, SeqCst);
        true
    }

    fn run_batch(this: &Arc<Self>, batch: Q::Batch<'_>, w: &mut Worker) {
        if w.searching {
            w.searching = false;
            // Leave the searching count. If nobody sleeps, a new worker takes it over in the same
            // read-modify-write (it is counted as live, unparked and searching): the next job has
            // someone to find it, and no producer sees the pool without a spare worker in between.
            let mut cur = this.state.load(SeqCst);
            let (prev, grow) = loop {
                let s = State(cur);
                let grow = !s.is_shutdown() && s.sleeping() == 0 && s.live() < this.config.max_threads;
                let next = if grow { cur + LIVE_ONE + UNPARK_ONE } else { cur - SEARCH_ONE };
                match this.state.compare_exchange_weak(cur, next, SeqCst, SeqCst) {
                    Ok(_) => break (s, grow),
                    Err(actual) => cur = actual,
                }
            };
            if grow {
                // A failure gives the counts back (with the last searcher's re-check); the pool
                // then lacks its spare worker until `start_spare` succeeds.
                let _ = Self::start_reserved(this);
            } else if prev.searching() == 1 && this.has_work_after_fence() {
                // The last searcher found work; producers that pushed while it searched did not
                // wake anyone, so hand over to the next worker if work is left in a lane.
                this.notify_one();
            }
        } else {
            let s = State(this.state.load(Relaxed));
            if s.lacks_spare() && s.live() < this.config.max_threads {
                // Only after a thread start failed: try again.
                Self::start_spare(this);
            }
        }
        for job in batch {
            // A job is expected to catch the panic of its own work; this guards the rest (and the counts).
            guarded(move || job.run());
            // At shutdown, drop the batch (its rest stays queued) and drain with the others.
            if this.state().is_shutdown() {
                break;
            }
        }
    }

    fn park(&self, parker: &Parker, slot: usize, w: &mut Worker) -> Parked {
        let notified = &self.slots[slot].notified;
        // Claimable first, then counted as sleeping (module docs, "Sleepers").
        self.sleeping.set(slot);
        let dec = UNPARK_ONE + if w.searching { SEARCH_ONE } else { 0 };
        let prev = State(self.state.fetch_sub(dec, SeqCst));
        let was_searching = std::mem::replace(&mut w.searching, false);
        if prev.is_shutdown() {
            // The sweep may have passed before our bit was set. Take it back, unless someone
            // claimed it: then the notification is on its way.
            if self.sleeping.clear(slot) {
                self.state.fetch_add(dec, SeqCst);
                w.searching = was_searching;
                return Parked::Shutdown;
            }
        } else if State(prev.0 - dec).searching() == 0 && self.has_work_after_fence() {
            // Nobody searches now. A job pushed while a worker searched woke nobody, and the last
            // searcher, if it found a job, could not wake us: we were not counted as sleeping
            // yet. So look again, whether we searched or not; a wake may well choose us.
            self.notify_one();
        }

        // `None`: no keep-alive, or one too long for an `Instant` (the worker never times out).
        let keep_deadline_from = |now: Instant| self.config.keep_alive.and_then(|k| now.checked_add(k));
        let mut keep_deadline = keep_deadline_from(Instant::now());
        loop {
            if notified.swap(false, Acquire) {
                // The waker counted us as unparked and searching.
                w.searching = true;
                break Parked::Woken;
            }
            let now = keep_deadline.map(|_| Instant::now());
            if let (Some(now), Some(d)) = (now, keep_deadline)
                && now >= d
            {
                // Slept `keep_alive` without a wake: leave if the pool can spare us.
                if self.leave_live_count() {
                    if self.sleeping.clear(slot) {
                        break Parked::Exit;
                    }
                    // A waker claimed us meanwhile: we were woken after all.
                    self.state.fetch_add(LIVE_ONE, SeqCst);
                }
                // Not now: ask again after another `keep_alive`, and sleep meanwhile. Without a clock
                // (`HAS_CLOCK`) a worker asks once per park.
                let retry = self.config.keep_alive.filter(|_| HAS_CLOCK);
                keep_deadline = retry.and_then(|k| now.checked_add(k.max(KEEP_ALIVE_RETRY_MIN)));
                continue;
            }
            let timeout = keep_deadline.zip(now).map(|(d, now)| d.saturating_duration_since(now));
            parker.park(timeout);
        }
    }

    /// A sleeper that timed out leaves the live count, if the pool is above `core_threads`, another
    /// worker is counted as sleeping, and no shutdown began.
    fn leave_live_count(&self) -> bool {
        let mut cur = self.state.load(SeqCst);
        loop {
            let s = State(cur);
            if s.is_shutdown() || s.live() <= self.config.core_threads || s.sleeping() <= 1 {
                return false;
            }
            match self.state.compare_exchange_weak(cur, cur - LIVE_ONE, SeqCst, SeqCst) {
                Ok(_) => return true,
                Err(actual) => cur = actual,
            }
        }
    }

    /// At shutdown (the bit seen): take every queued job, running the mandatory ones.
    fn drain(&self) {
        // Pairs with the producers' fence: a push whose producer did not see the shutdown bit
        // fenced before the bit was set, so its job is visible after this fence.
        fence(SeqCst);
        self.queue.drain_all(|job: J| {
            if job.is_mandatory() {
                guarded(move || job.run());
            } else {
                drop_job(job);
            }
        });
    }

    /// An unparked worker leaves at shutdown.
    fn exit(&self, searching: bool) {
        let dec = LIVE_ONE + UNPARK_ONE + if searching { SEARCH_ONE } else { 0 };
        self.left(State(self.state.fetch_sub(dec, SeqCst)));
    }

    /// A live count was removed; `prev` is the state before. The last one to leave a shut-down
    /// pool cancels what producers pushed after the workers' drain (module docs, "Shutdown"), then
    /// wakes the thread waiting in [`shutdown`](Self::shutdown).
    fn left(&self, prev: State) {
        if !(prev.is_shutdown() && prev.live() == 1) {
            return;
        }
        // Pairs with the producers' fence: a producer that saw `live > 0` fenced before our
        // read-modify-write, so its job is visible here.
        fence(SeqCst);
        self.queue.drain_all(drop_job);
        let waiter = self.waiter.swap(ptr::null_mut(), AcqRel);
        if !waiter.is_null() {
            // SAFETY: from `Arc::into_raw` in `shutdown`; the swap gave this thread that reference.
            let waiter = unsafe { Arc::from_raw(waiter) };
            waiter.unpark();
        }
    }

    // ===== shutdown =====

    /// Whether the shutdown has begun. Read with `Acquire`: it pairs with the `SeqCst` update in
    /// [`begin_shutdown`](Self::begin_shutdown), and the bit never clears.
    #[inline]
    pub fn is_shutdown(&self) -> bool {
        State(self.state.load(Acquire)).is_shutdown()
    }

    /// Flag the shutdown and wake every sleeper. `false` if it had begun already.
    pub fn begin_shutdown(&self) -> bool {
        if self.state.fetch_or(SHUTDOWN, SeqCst) & SHUTDOWN != 0 {
            return false;
        }
        for w in 0..self.sleeping.word_count() {
            let bits = self.sleeping.take_word(w);
            if bits == 0 {
                continue;
            }
            // Count them as unparked searchers before they wake (and leave those counts).
            self.state.fetch_add(u64::from(bits.count_ones()) * (UNPARK_ONE + SEARCH_ONE), SeqCst);
            let mut rest = bits;
            while rest != 0 {
                self.notify_slot(w * 64 + rest.trailing_zeros() as usize);
                rest &= rest - 1;
            }
        }
        true
    }

    /// Shut down and wait for the workers (running jobs finish, mandatory queued jobs run, the
    /// others are cancelled). `None` waits as long as it takes. `false` if the timeout elapsed
    /// first, or if called from a worker (which cannot wait for itself).
    pub fn shutdown(&self, timeout: Option<Duration>) -> bool {
        self.begin_shutdown();
        // A worker waits for any pool but its own.
        if worker_pool() == std::ptr::from_ref(self).addr() {
            return false;
        }
        // A timeout too large for an `Instant` waits as long as it takes.
        let deadline = timeout.and_then(|d| Instant::now().checked_add(d));
        let parker = Parker::new();
        // The last worker to leave wakes the thread registered in `waiter`, and takes that
        // registration (its reference). `me` keeps the address ours while we compare it below.
        let me = Arc::new(parker.unparker());
        let mine = Arc::as_ptr(&me).cast_mut();
        let in_time = loop {
            // Register before every look at the state, not once: a worker leaving on keep-alive
            // as the shutdown began may take its live count back after the last worker took our
            // registration, and then leaves as the last one itself (module docs, "Shutdown").
            // A read-modify-write, so it sees the last worker's swap. If another caller is
            // registered, poll instead.
            let offered = Arc::into_raw(me.clone()).cast_mut();
            let registered = match self.waiter.compare_exchange(ptr::null_mut(), offered, AcqRel, Acquire) {
                Ok(_) => true,
                Err(current) => {
                    // SAFETY: from `Arc::into_raw` just above, not shared.
                    drop(unsafe { Arc::from_raw(offered) });
                    current == mine
                }
            };
            if self.state().live() == 0 {
                break true;
            }
            let poll = (!registered).then_some(Duration::from_millis(1));
            match deadline {
                None => parker.park(poll),
                Some(d) => {
                    let now = Instant::now();
                    if now >= d {
                        break false;
                    }
                    parker.park(Some(poll.map_or(d - now, |p| p.min(d - now))));
                }
            }
        };
        // Unregister, unless the last worker took the registration (and drops it).
        if self.waiter.compare_exchange(mine, ptr::null_mut(), AcqRel, Acquire).is_ok() {
            // SAFETY: the reference the registration held; `me` keeps the address from reuse.
            drop(unsafe { Arc::from_raw(mine) });
        }
        drop(me);
        if !in_time {
            return false;
        }
        for slot in self.slots.iter() {
            slot.join();
        }
        true
    }

    /// The state word, and the jobs queued.
    pub fn snapshot(&self) -> (State, usize) {
        (self.state(), self.queue.len())
    }

    /// A producer with a new lane, for the calling thread.
    pub fn producer(this: &Arc<Self>) -> Producer<J, Q> {
        Producer { lane: this.queue.register(), shared: this.clone() }
    }
}

/// Cancel a job (its `Drop` reports the cancellation); a panic there must not take the worker.
fn drop_job<J>(job: J) {
    guarded(move || drop(job));
}

// ===== producers =====

/// A lane of the queue and the pool it pushes to. It does not own the pool: it keeps the pool's memory,
/// not the pool running. `!Sync` (the lane is), so one thread at a time pushes to the lane.
/// Dropping it releases the lane; its queued jobs stay and are still taken.
pub struct Producer<J: Job, Q: JobQueue<J>> {
    lane: Q::Lane,
    shared: Arc<Shared<J, Q>>,
}

impl<J: Job, Q: JobQueue<J>> Producer<J, Q> {
    /// Push `job` to the lane, and wake a worker for it if one is needed. After the shutdown the job is dropped, here or by the
    /// last worker to leave.
    #[inline]
    pub fn schedule(&self, job: J) {
        // SAFETY: the lane belongs to this producer, which is `!Sync`.
        unsafe { self.shared.queue.push(&self.lane, job) };
        Shared::after_push(&self.shared, &self.lane);
    }

    /// The pool this producer pushes to.
    #[inline]
    pub fn pool(&self) -> &Arc<Shared<J, Q>> {
        &self.shared
    }
}

impl<J: Job, Q: JobQueue<J>> Drop for Producer<J, Q> {
    fn drop(&mut self) {
        // Before `shared` drops: the lane points into the queue.
        self.shared.queue.release(&self.lane);
    }
}
