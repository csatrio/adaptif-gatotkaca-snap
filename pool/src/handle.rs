//! The safe way into the blocking pool: [`BlockingPool`], which owns a pool of [`crate::blocking`] on rings, and each thread's lane
//! into it. From `src/blocking/mod.rs` of `adaptif-gatotkaca-threadpool` (its `GkThreadPool`), without the task and its join handle:
//! the job is the caller's own type.
//!
//! [`BlockingPool::spawn`] queues a job for a worker thread. Each thread that spawns pushes to its own lane in the queue, so several
//! threads can spawn without sharing a write path.
//!
//! Lanes belong to threads, not to the pool's owner: the owner is `Sync`, and two threads must never push to one lane. A thread's
//! first `spawn` on a pool registers a [`Producer`] (a lane and a reference to the pool) in the thread-local [`LANES`]; every later
//! spawn of that thread on that pool uses it. A producer does not own the pool: it keeps the pool's memory, not the pool running.
//! It goes, releasing its lane (queued jobs are still taken), when:
//! - the thread exits (the thread-local's destructor);
//! - the thread drops the pool;
//! - the thread registers a lane on another pool, and this pool has been shut down.
//!
//! A push runs inside a shared borrow of the table (no reference count on the hot path). It may run user code (a cancelled job's
//! captures drop, its waker wakes) that spawns again on this thread: a shared borrow again, or, for a change of the table, a
//! `try_borrow_mut` that finds it in use and does without (a one-off lane for that job, or no pruning). A producer is dropped only
//! after the mutable borrow ends: its drop may free the pool, and run user code.
//!
//! The table holds the lanes of pools of any job type, so an entry is the producer behind `dyn Any`, beside the address of its pool.
//! The producer keeps that pool's memory, so the address is no other pool's while the entry is there.

use std::{any::Any, cell::RefCell, fmt, io, time::Duration};

use crate::{
    blocking::{Config, Job, Producer, Shared},
    idle::MAX_THREADS,
    lanes::RingQueue,
    sync::Arc,
};

/// Jobs each spawning thread's ring holds at first, as in the source. A full ring doubles; it keeps the size of its largest burst.
const RING: usize = 256;

type Pool<J> = Shared<J, RingQueue<J>>;
type RingProducer<J> = Producer<J, RingQueue<J>>;

/// A thread's lane on a pool of some job type.
trait ThreadLane: Any {
    /// Whether the pool has been shut down: nothing pushed here runs any more.
    fn is_dead(&self) -> bool;
}

impl<J: Job> ThreadLane for RingProducer<J> {
    fn is_dead(&self) -> bool {
        self.pool().is_shutdown()
    }
}

struct Entry {
    /// The address of the pool, to find the entry by. Compared, never dereferenced.
    pool: usize,
    lane: Box<dyn ThreadLane>,
}

type Lanes = RefCell<Vec<Entry>>;

thread_local! {
    /// This thread's producer on each pool it spawns on (module docs).
    static LANES: Lanes = const { RefCell::new(Vec::new()) };
}

/// Take this thread's lanes that `remove` selects out of the table, unless a push up the stack uses it. The caller drops them after
/// the borrow ends (module docs).
fn take_lanes(lanes: &Lanes, remove: impl FnMut(&mut Entry) -> bool) -> Vec<Entry> {
    lanes.try_borrow_mut().map(|mut table| table.extract_if(.., remove).collect()).unwrap_or_default()
}

/// How many pools the calling thread has a lane on. For the tests.
#[doc(hidden)]
pub fn thread_lanes() -> usize {
    LANES.try_with(|lanes| lanes.borrow().len()).unwrap_or(0)
}

/// A pool of threads for blocking work, which grows and shrinks on demand. Its jobs are of one type, [`Job`].
///
/// - **Lanes.** The pool is `Send + Sync`: share it by reference or in an `Arc`. Each thread that spawns gets its own queue lane on
///   its first `spawn`, released when the thread exits; its queued jobs are still taken.
/// - **Elastic.** It starts `core_threads` workers and adds one whenever a worker picks up a job while no other worker is idle, up
///   to `max_threads`, so a job always finds a worker to wake. Threads are started by pool threads, not by the spawning thread; only
///   after the system refused a thread does the next `spawn` try to start it. A worker idle for `keep_alive` exits while more than
///   `core_threads` workers exist and another one is idle.
/// - **Wakes** follow tokio's protocol: a spawn costs the caller a `SeqCst` fence and one load of the pool's state and, only when
///   no worker is looking for work and one sleeps, one wake.
/// - **Shutdown** begins with [`shutdown`](Self::shutdown), or when the pool is dropped: running jobs finish, queued
///   [mandatory](Job::is_mandatory) jobs run, the other queued jobs are dropped, and so are jobs spawned afterwards. A thread's lane
///   does not keep the pool running; it keeps the pool's memory until that thread exits or spawns on another pool.
pub struct BlockingPool<J: Job> {
    shared: Arc<Pool<J>>,
}

impl<J: Job> BlockingPool<J> {
    /// Start the pool, with its `core_threads` threads (at least 1; `max_threads` is 1 to 32767).
    ///
    /// # Errors
    /// If a thread cannot be started, or the thread name contains a NUL byte.
    pub fn start(mut config: Config) -> io::Result<Self> {
        config.max_threads = config.max_threads.clamp(1, MAX_THREADS);
        config.core_threads = config.core_threads.clamp(1, config.max_threads);
        Ok(Self { shared: Shared::start(RingQueue::new(RING), config)? })
    }

    /// Queue `job` for a worker thread, through the calling thread's lane. A job that is still queued when the pool shuts down runs
    /// if it is [mandatory](Job::is_mandatory), and is dropped if not. A job spawned after the shutdown began is dropped, on this
    /// thread or on a worker's, unless a worker still on its way out takes it first.
    ///
    /// # Panics
    /// If the calling thread already has 2^30 jobs queued on this pool (its ring cannot grow).
    #[inline]
    pub fn spawn(&self, job: J) {
        let mut job = Some(job);
        let _ = LANES.try_with(|lanes| {
            if !self.push_to_thread_lane(lanes, &mut job) {
                self.add_thread_lane(lanes);
                self.push_to_thread_lane(lanes, &mut job);
            }
        });
        // No lane: the thread's thread-locals are being destroyed, or a push up the stack uses the table. A lane for this job alone.
        if let Some(job) = job {
            Shared::producer(&self.shared).schedule(job);
        }
    }

    fn address(&self) -> usize {
        Arc::as_ptr(&self.shared).addr()
    }

    /// Push `job` (taking it) if this thread has a lane on the pool.
    #[inline]
    fn push_to_thread_lane(&self, lanes: &Lanes, job: &mut Option<J>) -> bool {
        let table = lanes.borrow();
        let address = self.address();
        let Some(entry) = table.iter().find(|entry| entry.pool == address) else { return false };
        // The entry keeps the pool at that address, so it is this pool, and the lane is of its job type.
        let lane: &dyn Any = &*entry.lane;
        let Some(producer) = lane.downcast_ref::<RingProducer<J>>() else { return false };
        if let Some(job) = job.take() {
            producer.schedule(job);
        }
        true
    }

    #[cold]
    #[inline(never)]
    fn add_thread_lane(&self, lanes: &Lanes) {
        // The lanes of pools that were shut down: nothing spawned there runs again.
        let dead = take_lanes(lanes, |entry| entry.lane.is_dead());
        if let Ok(mut table) = lanes.try_borrow_mut() {
            table.push(Entry { pool: self.address(), lane: Box::new(Shared::producer(&self.shared)) });
        }
        drop(dead);
    }

    /// Whether the pool has begun shutting down. Once `true`, it stays `true`. Threads may still be finishing their jobs.
    #[must_use]
    pub fn is_shutdown(&self) -> bool {
        self.shared.is_shutdown()
    }

    /// Shut the pool down and wait for its threads to exit, at most for `timeout`; `None`, or a timeout too large to represent,
    /// waits as long as it takes. Running jobs finish, queued mandatory jobs run, the others are dropped. Returns whether all
    /// threads exited in time; always `false` when called from one of this pool's threads (which cannot wait for itself). The pool
    /// is shut down whatever the answer.
    pub fn shutdown(&self, timeout: Option<Duration>) -> bool {
        self.shared.shutdown(timeout)
    }

    /// Counts of threads and queued jobs.
    pub fn stats(&self) -> Stats {
        let (state, queued) = self.shared.snapshot();
        Stats { threads: state.live(), idle_threads: state.sleeping(), searching_threads: state.searching(), queued }
    }

    /// Lanes made so far, released ones included. For the tests.
    #[doc(hidden)]
    pub fn lanes(&self) -> usize {
        self.shared.queue().lanes()
    }

    /// The next `n` thread starts fail, as if the system refused them. For the tests.
    #[doc(hidden)]
    pub fn refuse_thread_starts(&self, n: usize) {
        self.shared.refuse_thread_starts(n);
    }
}

impl<J: Job> Drop for BlockingPool<J> {
    fn drop(&mut self) {
        // The owner takes the pool with it, without waiting.
        self.shared.begin_shutdown();
        // This thread's lane goes now, with the pool's memory it keeps (other threads' lanes go at their exit or next new lane).
        let address = self.address();
        drop(LANES.try_with(|lanes| take_lanes(lanes, |entry| entry.pool == address)));
    }
}

impl<J: Job> fmt::Debug for BlockingPool<J> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("BlockingPool").field("stats", &self.stats()).finish()
    }
}

/// Counts of a [`BlockingPool`], read without locks (each field is exact, together they are a snapshot of a moving pool).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub struct Stats {
    /// Worker threads alive.
    pub threads: usize,
    /// Workers parked, waiting for a job.
    pub idle_threads: usize,
    /// Workers looking for a job.
    pub searching_threads: usize,
    /// Jobs queued, not yet started.
    pub queued: usize,
}
