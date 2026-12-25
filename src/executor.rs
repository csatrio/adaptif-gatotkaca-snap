//! Runs tasks on the task pool and blocking calls on the blocking pool.
//!
//! # Seats
//!
//! A task holds a thread only while it is polled. Tasks that are ready wait in one queue; at most `workers` threads, the seats, take
//! tasks from it, poll each once and go on to the next. So one thread serves any number of waiting tasks. A seat is a short job of the
//! task pool: it is taken when a task becomes ready while a seat is free, and given back when the queue is empty. The queue and the free
//! seats are behind one lock, so a thread that leaves cannot miss a task that arrives.
//!
//! A task that is woken or spawned by a task does not start on another thread at once. It is the next one of the same thread, after the poll
//! that woke it, as in tokio: what one task passes to another in several steps is then seen as a whole. If the poll wakes a second one, the
//! first goes to the queue. Such tasks run at most [`MAX_IN_ROW`] times in a row, on the budget of the poll they came from, so that two tasks
//! that keep waking each other do not hold up the queue.
//!
//! [`Executor::block_in_place`] gives its seat to another thread for the rest of the poll, and what it was to run next to the queue.
//!
//! # Pinned tasks
//!
//! Each worker index has a thread of its own for futures that are not `Send`, started on first use: a job of the task pool that ends with
//! the runtime. Its tasks are only ever queued there.
//!
//! # A runtime of the calling thread
//!
//! With [`Flavor::CurrentThread`] nobody takes seats: the thread in `block_on` runs the queue between the polls of its own future.

use std::collections::{HashMap, VecDeque};
use std::future::Future;
use std::io;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Condvar, Mutex, MutexGuard, OnceLock, Weak};
use std::thread::{self, Thread};
use std::time::{Duration, Instant};

use adaptif_gatotkaca_snap_io::Reactor;
use adaptif_gatotkaca_snap_task::{self as task, AbortHandle, JoinHandle, Runnable, Schedule};
use adaptif_gatotkaca_threadpool::GkThreadPool;

use crate::budget;
use crate::cancellation::CancellationToken;
use crate::context::{self, Kind, Worker};
use crate::handle::SnapHandle;
use crate::sync::{lock, wait, wait_until};

/// How many threads may be inside `block_in_place` beyond the seats, and the default limit of the blocking pool, as in tokio.
const DEFAULT_BLOCKING_THREADS: usize = 512;
/// How long a clean shutdown waits for the threads, which have nothing left to do.
const THREADS_LEAVE: Duration = Duration::from_secs(1);
/// Tasks a current-thread runtime runs before it looks at the future of `block_on` again. smol's number is 200, tokio's 61.
const TASKS_BETWEEN_POLLS: usize = 61;
/// How many tasks a seat runs ahead of the queue because the one before woke them, as in tokio.
const MAX_IN_ROW: usize = 3;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Flavor {
    /// Tasks run on the task pool.
    Pool,
    /// Tasks run on the thread that is in `block_on`.
    CurrentThread,
}

pub(crate) struct Executor {
    me: Weak<Executor>,
    /// Which runtime of the process.
    pub(crate) runtime: u64,
    pub(crate) flavor: Flavor,
    workers: usize,
    max_blocking: usize,
    /// Cancelled when the shutdown begins.
    pub(crate) shutdown: CancellationToken,
    /// Run by the admin thread.
    pub(crate) reactor: Arc<Reactor>,
    /// Both pools start with their first job.
    task_pool: OnceLock<GkThreadPool>,
    blocking_pool: OnceLock<GkThreadPool>,
    run: Mutex<Run>,
    pinned: Vec<Pinned>,
    next_pinned: AtomicUsize,
    next_id: AtomicU64,
    live: Mutex<Live>,
    /// Notified when the last task of a closed executor has ended.
    drained: Condvar,
}

/// The tasks that are ready, and who runs them.
struct Run {
    queue: VecDeque<Runnable>,
    seats: Vec<Seat>,
    free_seats: Vec<usize>,
    /// Threads that gave their seat away and have not left yet.
    lent: usize,
    /// The thread that runs the queue of a current-thread runtime, and the others that would.
    driver: Option<Thread>,
    waiting_drivers: Vec<Thread>,
    /// Shutting down by force: nothing is run any more.
    closed: bool,
}

#[derive(Default)]
struct Seat {
    /// Woken by the task that is being polled on this seat: runs after it, ahead of the queue.
    next: Option<Runnable>,
    /// How many tasks have run ahead of the queue since the last one from there.
    in_row: usize,
}

/// The queue of one pinned thread.
#[derive(Default)]
struct Pinned {
    state: Mutex<PinnedState>,
    changed: Condvar,
}

#[derive(Default)]
struct PinnedState {
    queue: VecDeque<Runnable>,
    /// Tasks that have not ended. The thread stays for them.
    tasks: usize,
    started: bool,
    stop: bool,
}

/// Every task that has not ended.
#[derive(Default)]
struct Live {
    closed: bool,
    tasks: HashMap<u64, Entry>,
}

struct Entry {
    abort: AbortHandle,
    /// Blocking work that a shutdown must not cancel.
    mandatory: bool,
}

impl Executor {
    pub(crate) fn new(flavor: Flavor, workers: usize, max_blocking: Option<usize>) -> io::Result<Arc<Self>> {
        let reactor = Reactor::new()?;
        static RUNTIMES: AtomicU64 = AtomicU64::new(1);
        let run = Run {
            queue: VecDeque::new(),
            seats: (0..workers).map(|_| Seat::default()).collect(),
            // The lowest index is taken first.
            free_seats: if flavor == Flavor::Pool { (0..workers).rev().collect() } else { Vec::new() },
            lent: 0,
            driver: None,
            waiting_drivers: Vec::new(),
            closed: false,
        };
        let this = Arc::new_cyclic(|me| Self {
            me: me.clone(),
            runtime: RUNTIMES.fetch_add(1, Ordering::Relaxed),
            flavor,
            workers,
            max_blocking: max_blocking.unwrap_or(DEFAULT_BLOCKING_THREADS),
            shutdown: CancellationToken::new(),
            reactor: reactor.clone(),
            task_pool: OnceLock::new(),
            blocking_pool: OnceLock::new(),
            run: Mutex::new(run),
            pinned: (0..workers).map(|_| Pinned::default()).collect(),
            next_pinned: AtomicUsize::new(0),
            next_id: AtomicU64::new(1),
            live: Mutex::default(),
            drained: Condvar::new(),
        });
        if flavor == Flavor::Pool {
            // Started now, so that a system that refuses threads is an error here and not a surprise later.
            let _ = this.task_pool.set(this.build_task_pool()?);
            let _ = this.blocking_pool.set(this.build_blocking_pool()?);
        }
        Ok(this)
    }

    fn build_task_pool(&self) -> io::Result<GkThreadPool> {
        // Seats, pinned threads, and those that gave their seat away. With room for all, the pool never queues a job behind a long one.
        let most = 2 * self.workers + self.max_blocking;
        GkThreadPool::builder().core_threads(1).max_threads(most).thread_name("snap-task").build()
    }

    fn build_blocking_pool(&self) -> io::Result<GkThreadPool> {
        GkThreadPool::builder().core_threads(1).max_threads(self.max_blocking).thread_name("snap-blocking").build()
    }

    /// The pool in `cell`, started if this is its first use. `None` if the system refuses the thread, or the runtime has ended.
    fn pool<'a>(&self, cell: &'a OnceLock<GkThreadPool>, build: fn(&Self) -> io::Result<GkThreadPool>) -> Option<&'a GkThreadPool> {
        if cell.get().is_none() {
            // Of two threads here at once one drops its pool again, unused.
            let _ = cell.set(build(self).ok()?);
        }
        cell.get()
    }

    fn arc(&self) -> Option<Arc<Self>> {
        self.me.upgrade()
    }

    pub(crate) fn workers(&self) -> usize {
        self.workers
    }

    /// Whether the shutdown has begun.
    pub(crate) fn is_closed(&self) -> bool {
        lock(&self.live).closed
    }

    /// Tasks and blocking calls that have not ended.
    pub(crate) fn live_tasks(&self) -> usize {
        lock(&self.live).tasks.len()
    }

    // ===== spawning =====

    pub(crate) fn next_id(&self) -> u64 {
        self.next_id.fetch_add(1, Ordering::Relaxed)
    }

    /// Schedules a new task, or cancels it if the shutdown has begun.
    fn launch<T>(&self, runnable: Runnable, handle: JoinHandle<T>, mandatory: bool) -> JoinHandle<T> {
        let mut live = lock(&self.live);
        if live.closed {
            drop(live);
            drop(runnable);
            return handle;
        }
        live.tasks.insert(handle.id(), Entry { abort: handle.abort_handle(), mandatory });
        drop(live);
        runnable.schedule();
        handle
    }

    pub(crate) fn spawn<F>(self: &Arc<Self>, future: F) -> JoinHandle<F::Output>
    where
        F: Future + Send + 'static,
        F::Output: Send + 'static,
    {
        let (runnable, handle) = task::spawn(self.next_id(), future, self.clone());
        self.launch(runnable, handle, false)
    }

    /// For a current-thread runtime: a future that stays on this thread, which is the one that will be in `block_on`.
    pub(crate) fn spawn_here<F>(self: &Arc<Self>, future: F) -> JoinHandle<F::Output>
    where
        F: Future + 'static,
        F::Output: 'static,
    {
        let (runnable, handle) = task::spawn_here(self.next_id(), future, self.clone());
        self.launch(runnable, handle, false)
    }

    pub(crate) fn next_pinned(&self) -> usize {
        self.next_pinned.fetch_add(1, Ordering::Relaxed) % self.workers
    }

    pub(crate) fn spawn_pinned<M, F>(self: &Arc<Self>, index: usize, make: M) -> JoinHandle<F::Output>
    where
        M: FnOnce() -> F + Send + 'static,
        F: Future + 'static,
        F::Output: Send + 'static,
    {
        self.check_worker(index);
        lock(&self.pinned[index].state).tasks += 1;
        let (runnable, handle) = task::spawn_local(self.next_id(), make, Arc::new(OnPinned { executor: self.clone(), index }));
        self.launch(runnable, handle, false)
    }

    pub(crate) fn check_worker(&self, index: usize) {
        assert!(index < self.workers, "no worker {index}: the runtime has {}", self.workers);
    }

    pub(crate) fn spawn_blocking<F, T>(self: &Arc<Self>, work: F, mandatory: bool) -> JoinHandle<T>
    where
        F: FnOnce() -> T + Send + 'static,
        T: Send + 'static,
    {
        // A task whose one poll is the call: it can be cancelled until it starts, and not after.
        let mut work = Some(work);
        let call = std::future::poll_fn(move |_| match work.take() {
            Some(work) => std::task::Poll::Ready(work()),
            None => std::task::Poll::Pending,
        });
        let (runnable, handle) = task::spawn(self.next_id(), call, Arc::new(OnBlocking { executor: self.clone(), mandatory }));
        self.launch(runnable, handle, mandatory)
    }

    /// A task ended.
    fn ended(&self, id: u64) {
        let mut live = lock(&self.live);
        let entry = live.tasks.remove(&id);
        let last = live.closed && live.tasks.is_empty();
        drop(live);
        drop(entry);
        if last {
            self.drained.notify_all();
            self.unpark_driver();
        }
    }

    // ===== seats =====

    /// The seat this thread polls a task on. `None` also inside `block_in_place`, where it may not come back soon.
    fn seat_here(&self) -> Option<usize> {
        let worker = context::worker()?;
        (worker.runtime == self.runtime && worker.kind == Kind::Seat && !worker.may_block).then_some(worker.index)
    }

    /// Appends `task` to the queue, and has a free seat taken for it if `new_seat`.
    fn push(&self, mut run: MutexGuard<'_, Run>, task: Runnable, new_seat: bool) {
        if run.closed {
            drop(run);
            // Cancelled: its future is dropped here.
            drop(task);
            return;
        }
        run.queue.push_back(task);
        let seat = if new_seat { run.free_seats.pop() } else { None };
        let driver = run.driver.clone();
        drop(run);
        if let Some(seat) = seat {
            self.take_seat(seat);
        }
        if let Some(driver) = driver {
            driver.unpark();
        }
    }

    /// Starts a thread of the task pool on `seat`.
    fn take_seat(&self, seat: usize) {
        if let (Some(this), Some(pool)) = (self.arc(), self.pool(&self.task_pool, Self::build_task_pool)) {
            drop(pool.spawn_mandatory(move || this.run_seat(seat)));
        }
    }

    fn run_seat(self: Arc<Self>, seat: usize) {
        let _current = context::enter(SnapHandle::of(self.clone()));
        let _worker = context::set_worker(Some(Worker { runtime: self.runtime, index: seat, kind: Kind::Seat, may_block: false }));
        loop {
            let mut run = lock(&self.run);
            let Some(task) = run.queue.pop_front() else {
                run.free_seats.push(seat);
                return;
            };
            drop(run);
            if !budget::with_full(|| self.run_in_row(seat, task)) {
                return;
            }
        }
    }

    /// Polls `task`, then the one it woke, and so on. `false` if one of them gave the seat away.
    fn run_in_row(&self, seat: usize, mut task: Runnable) -> bool {
        loop {
            task.run();
            let mut run = lock(&self.run);
            if context::worker().is_some_and(|worker| worker.kind == Kind::Lent) {
                run.lent -= 1;
                return false;
            }
            let place = &mut run.seats[seat];
            let Some(next) = place.next.take() else {
                place.in_row = 0;
                return true;
            };
            if !budget::has_remaining() {
                place.in_row = 0;
                // This thread goes to the queue now, so nobody needs to be called for it.
                run.queue.push_back(next);
                return true;
            }
            place.in_row += 1;
            task = next;
        }
    }

    /// Runs `work`, which may block. If this thread has a seat it gives it away first, for the rest of the poll.
    pub(crate) fn block_in_place<R>(&self, work: impl FnOnce() -> R) -> R {
        let Some(worker) = context::worker() else { return work() };
        if worker.runtime == self.runtime && worker.kind == Kind::Seat {
            let mut run = lock(&self.run);
            // It would wait for as long as this thread blocks.
            if let Some(next) = run.seats[worker.index].next.take() {
                self.push(run, next, true);
                run = lock(&self.run);
            }
            // Without room for one more thread it keeps the seat, and blocks it.
            if run.lent < self.max_blocking && !run.closed {
                run.lent += 1;
                run.seats[worker.index].in_row = 0;
                context::update_worker(|worker| worker.kind = Kind::Lent);
                let more = !run.queue.is_empty();
                if !more {
                    run.free_seats.push(worker.index);
                }
                drop(run);
                if more {
                    self.take_seat(worker.index);
                }
            }
        }
        // Read again: it may have changed just above, and must stay changed.
        let after = context::worker();
        let _guard = context::set_worker(after.map(|worker| Worker { may_block: true, ..worker }));
        work()
    }

    // ===== pinned threads =====

    fn push_pinned(&self, index: usize, task: Runnable) {
        let pinned = &self.pinned[index];
        let mut state = lock(&pinned.state);
        if state.stop && !state.started {
            // The shutdown came before the thread did.
            drop(state);
            drop(task);
            return;
        }
        state.queue.push_back(task);
        let start = !std::mem::replace(&mut state.started, true);
        drop(state);
        pinned.changed.notify_one();
        if start && let (Some(this), Some(pool)) = (self.arc(), self.pool(&self.task_pool, Self::build_task_pool)) {
            drop(pool.spawn_mandatory(move || this.run_pinned(index)));
        }
    }

    fn run_pinned(self: Arc<Self>, index: usize) {
        let _current = context::enter(SnapHandle::of(self.clone()));
        let _worker = context::set_worker(Some(Worker { runtime: self.runtime, index, kind: Kind::Pinned, may_block: false }));
        let pinned = &self.pinned[index];
        let mut state = lock(&pinned.state);
        loop {
            if let Some(task) = state.queue.pop_front() {
                drop(state);
                budget::with_full(|| task.run());
                state = lock(&pinned.state);
            } else if state.stop && state.tasks == 0 {
                return;
            } else {
                state = wait(&pinned.changed, state);
            }
        }
    }

    // ===== a runtime of the calling thread =====

    /// Tries to make this thread the one that runs the queue. If another one does, this one is unparked when that ends.
    pub(crate) fn drive(&self) -> Option<Driver<'_>> {
        if self.flavor == Flavor::Pool {
            return None;
        }
        let mut run = lock(&self.run);
        if run.driver.is_some() {
            let me = thread::current();
            if run.waiting_drivers.iter().all(|waiting| waiting.id() != me.id()) {
                run.waiting_drivers.push(me);
            }
            return None;
        }
        run.driver = Some(thread::current());
        Some(Driver(self))
    }

    pub(crate) fn is_driver(&self) -> bool {
        lock(&self.run).driver.as_ref().is_some_and(|driver| driver.id() == thread::current().id())
    }

    fn unpark_driver(&self) {
        let driver = lock(&self.run).driver.clone();
        if let Some(driver) = driver {
            driver.unpark();
        }
    }

    // ===== shutdown =====

    /// Refuses new work from now on. `false` if that was so already.
    pub(crate) fn close(&self) -> bool {
        !std::mem::replace(&mut lock(&self.live).closed, true)
    }

    /// Waits until every task has ended, at most until `deadline`. The executor is closed.
    pub(crate) fn drain(&self, deadline: Option<Instant>) -> bool {
        if let Some(driver) = self.drive() {
            loop {
                if self.live_tasks() == 0 {
                    return true;
                }
                let left = deadline.map(|deadline| deadline.saturating_duration_since(Instant::now()));
                if left == Some(Duration::ZERO) {
                    return false;
                }
                driver.run_some();
                if driver.has_tasks() || self.live_tasks() == 0 {
                    continue;
                }
                match left {
                    None => thread::park(),
                    Some(left) => thread::park_timeout(left),
                }
            }
        }
        let mut live = lock(&self.live);
        while !live.tasks.is_empty() {
            if deadline.is_some_and(|deadline| Instant::now() >= deadline) {
                return false;
            }
            live = wait_until(&self.drained, live, deadline);
        }
        true
    }

    /// Cancels what is left, and lets the threads go. The futures of idle and queued tasks are dropped on this thread, those of
    /// pinned tasks on theirs; a task that is being polled ends with its poll. Mandatory blocking work that is queued still runs.
    pub(crate) fn stop(&self, clean: bool) {
        // First, so that a task cancelled below is dropped here instead of queued.
        let queued = {
            let mut run = lock(&self.run);
            run.closed = true;
            let next: Vec<Runnable> = run.seats.iter_mut().filter_map(|seat| seat.next.take()).collect();
            (std::mem::take(&mut run.queue), next)
        };
        let left: Vec<AbortHandle> =
            lock(&self.live).tasks.values().filter(|entry| !entry.mandatory).map(|entry| entry.abort.clone()).collect();
        left.iter().for_each(AbortHandle::abort);
        drop(queued);
        for pinned in &self.pinned {
            lock(&pinned.state).stop = true;
            pinned.changed.notify_all();
        }
        let wait = if clean { THREADS_LEAVE } else { Duration::ZERO };
        for pool in [&self.task_pool, &self.blocking_pool].into_iter().filter_map(OnceLock::get) {
            pool.shutdown_timeout(wait);
        }
    }
}

/// Tasks of the shared queue.
impl Schedule for Executor {
    fn schedule(&self, task: Runnable) {
        let mut run = lock(&self.run);
        let task = match self.seat_here() {
            Some(seat) if !run.closed && run.seats[seat].in_row < MAX_IN_ROW => run.seats[seat].next.replace(task),
            _ => Some(task),
        };
        if let Some(task) = task {
            self.push(run, task, true);
        }
    }

    /// To the end of the queue, also for a task that woke itself. This thread goes there next: another one is needed only if there is more to
    /// do than this task.
    fn reschedule(&self, task: Runnable) {
        let run = lock(&self.run);
        let more = self.seat_here().is_none_or(|seat| !run.queue.is_empty() || run.seats[seat].next.is_some());
        self.push(run, task, more);
    }

    fn release(&self, id: u64) {
        self.ended(id);
    }
}

/// Tasks of one pinned thread.
struct OnPinned {
    executor: Arc<Executor>,
    index: usize,
}

impl Schedule for OnPinned {
    fn schedule(&self, task: Runnable) {
        self.executor.push_pinned(self.index, task);
    }

    fn release(&self, id: u64) {
        let pinned = &self.executor.pinned[self.index];
        lock(&pinned.state).tasks -= 1;
        pinned.changed.notify_all();
        self.executor.ended(id);
    }
}

/// Blocking calls.
struct OnBlocking {
    executor: Arc<Executor>,
    mandatory: bool,
}

impl Schedule for OnBlocking {
    fn schedule(&self, task: Runnable) {
        let executor = &self.executor;
        // Without a pool, or once it is shut down, the closure is dropped, and the task with it is cancelled.
        let Some(pool) = executor.pool(&executor.blocking_pool, Executor::build_blocking_pool) else { return };
        let handle = SnapHandle::of(executor.clone());
        let call = move || {
            let _current = context::enter(handle);
            task.run();
        };
        drop(if self.mandatory { pool.spawn_mandatory(call) } else { pool.spawn(call) });
    }

    fn release(&self, id: u64) {
        self.executor.ended(id);
    }
}

/// This thread runs the queue of a current-thread runtime.
pub(crate) struct Driver<'a>(&'a Executor);

impl Driver<'_> {
    pub(crate) fn has_tasks(&self) -> bool {
        !lock(&self.0.run).queue.is_empty()
    }

    /// Runs tasks that are ready, a bounded number of them.
    pub(crate) fn run_some(&self) {
        let _worker = context::set_worker(Some(Worker { runtime: self.0.runtime, index: 0, kind: Kind::Pinned, may_block: false }));
        for _ in 0..TASKS_BETWEEN_POLLS {
            let next = lock(&self.0.run).queue.pop_front();
            let Some(task) = next else { return };
            budget::with_full(|| task.run());
        }
    }
}

impl Drop for Driver<'_> {
    fn drop(&mut self) {
        let mut run = lock(&self.0.run);
        run.driver = None;
        let waiting = std::mem::take(&mut run.waiting_drivers);
        drop(run);
        waiting.iter().for_each(Thread::unpark);
    }
}

#[cfg(test)]
impl Executor {
    /// Free seats, and threads that gave theirs away.
    pub(crate) fn seats(&self) -> (usize, usize) {
        let run = lock(&self.run);
        (run.free_seats.len(), run.lent)
    }
}
