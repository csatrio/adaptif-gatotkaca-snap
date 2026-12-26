//! Runs tasks on the worker threads and blocking calls on the blocking pool.
//!
//! # Blocking calls
//!
//! A blocking call is a task whose one poll is the call. Its schedule gives the task itself to the blocking pool
//! (`adaptif-gatotkaca-snap-pool`), through the lane of the calling thread: a call allocates once, for its task. A task that the pool
//! drops unrun, at its shutdown, is cancelled by that.
//!
//! # Workers
//!
//! `workers` threads of the runtime's own, `snap-worker-<i>`, started with it, each take a ready task, poll it once and take the next. A
//! task holds a thread only while it is polled, so one thread serves any number of waiting tasks. Where ready tasks wait, and how workers
//! sleep and wake each other, is in `queues`. Each worker has a reactor of its own (`adaptif-gatotkaca-snap-io`): a worker without a task
//! sleeps in its poller, and runs the tasks whose events it sees there itself, so an event wakes one thread. [`Executor::sleep`] is where a
//! worker sleeps, and `Queues::wake` where one is woken. While a worker runs tasks its reactor is watched for it (`io/src/watch.rs`).
//!
//! A task that is woken or spawned by a task does not start on another thread at once. It is the next one of the same thread, after the poll
//! that woke it, as in tokio: what one task passes to another in several steps is then seen as a whole. If the poll wakes a second one, the
//! first goes to the ring. Only a few such tasks run in a row, on the budget of the poll they came from, so that two tasks that keep waking
//! each other do not hold up the ring.
//!
//! [`Executor::block_in_place`] gives the place of its thread, the worker's ring and all, to a thread of the blocking pool, which is that
//! worker from then on. When the poll has returned, the worker's own thread takes the place back, as soon as the other one is between two
//! tasks, and that one returns to its pool. So the thread of a worker is always the same one, but for the time of such a poll.
//!
//! # Pinned tasks
//!
//! Each worker index has a thread of its own for futures that are not `Send`, `snap-pinned-<i>`, started on first use, which ends with
//! the runtime. Its tasks are only ever queued there. It has a reactor of its own, made with it, and sleeps there.
//!
//! # Living tasks
//!
//! Every task that has not ended is in a list, for the shutdown to cancel. The list is in parts, each with its lock. The number of a task
//! says which part it is in, and a task gets its number from the part of the thread that spawns it: a worker spawns into its own part, and
//! takes a lock that another thread only takes for a task that ends elsewhere than it began.
//!
//! # A runtime of the calling thread
//!
//! With [`Flavor::CurrentThread`] there are no workers: the thread in `block_on` runs the queue between the polls of its own future, and
//! sleeps in the one reactor. Nothing polls it outside `block_on`.

use std::collections::{HashMap, VecDeque};
use std::future::Future;
use std::io;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Condvar, Mutex, OnceLock, Weak};
use std::task::Waker;
use std::thread::{self, ThreadId};
use std::time::{Duration, Instant};

use adaptif_gatotkaca_snap_io::{Parker, Reactors};
use adaptif_gatotkaca_snap_pool::{BlockingPool, Config, Job, MAX_WORKERS};
use adaptif_gatotkaca_snap_task::{self as task, AbortHandle, JoinHandle, Runnable, Schedule};

use crate::budget;
use crate::cancellation::CancellationToken;
use crate::context::{self, Kind, Worker};
use crate::handle::SnapHandle;
use crate::queues::Queues;
use crate::sync::{lock, wait_until};

/// How many threads may be inside `block_in_place` beyond the workers, and the default limit of the blocking pool, as in tokio.
const DEFAULT_BLOCKING_THREADS: usize = 512;
/// How long an idle thread of the blocking pool stays, beyond the first.
const BLOCKING_KEEP_ALIVE: Duration = Duration::from_secs(10);
/// How long a clean shutdown waits for the threads, which have nothing left to do.
const THREADS_LEAVE: Duration = Duration::from_secs(1);
/// Tasks a current-thread runtime runs before it looks at the future of `block_on` again. smol's number is 200, tokio's 61.
const TASKS_BETWEEN_POLLS: usize = 61;
/// Tasks a worker runs before it looks for events, as in tokio.
const TASKS_BETWEEN_EVENTS: usize = 61;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Flavor {
    /// Tasks run on the worker threads.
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
    /// One for each worker, which sleeps in it; one in all for a runtime of the calling thread.
    pub(crate) reactors: Arc<Reactors>,
    /// Started with a runtime that has workers, else with its first call.
    blocking_pool: OnceLock<BlockingPool<BlockingJob>>,
    queues: Queues,
    /// Threads that gave their place away and have not come back for it yet.
    lent: AtomicUsize,
    /// The workers and the pinned threads.
    threads: Threads,
    drivers: Mutex<Drivers>,
    pinned: Vec<Pinned>,
    next_pinned: AtomicUsize,
    live: Live,
}

/// The threads of the runtime's own, for the shutdown to join.
#[derive(Default)]
struct Threads {
    handles: Mutex<Vec<thread::JoinHandle<()>>>,
    /// How many of them have not returned.
    running: Mutex<usize>,
    /// One of them returned.
    left: Condvar,
}

/// Counts a thread out when it returns, however it does.
struct Leaves<'a>(&'a Threads);

impl Drop for Leaves<'_> {
    fn drop(&mut self) {
        *lock(&self.0.running) -= 1;
        self.0.left.notify_all();
    }
}

/// Who runs the queue of a current-thread runtime.
#[derive(Default)]
struct Drivers {
    current: Option<(ThreadId, Waker)>,
    /// The others that would.
    waiting: Vec<Waker>,
}

/// The queue of one pinned thread.
#[derive(Default)]
struct Pinned {
    state: Mutex<PinnedState>,
}

#[derive(Default)]
struct PinnedState {
    queue: VecDeque<Runnable>,
    /// Tasks that have not ended. The thread stays for them.
    tasks: usize,
    started: bool,
    stop: bool,
    /// The reactor of its thread, once that runs: where it sleeps.
    reactor: Option<usize>,
}

/// Every task that has not ended, in parts (module docs).
struct Live {
    /// The shutdown has begun. Read under the lock of a part before a task is added to it.
    closed: AtomicBool,
    /// A power of two of them: the low bits of a task's number say which. The last one is for threads that are no workers.
    parts: Box<[Part]>,
    /// For whoever waits for the last task of a closed executor: held while it looks and until it waits.
    gate: Mutex<()>,
    /// Notified, with the gate taken once, when the last task of a closed executor has ended.
    drained: Condvar,
}

/// On cache lines of its own: a worker's part is its own most of the time.
#[repr(align(128))]
struct Part {
    /// The next number of this part, without its low bits.
    next: AtomicU64,
    tasks: Mutex<HashMap<u64, Entry>>,
}

impl Live {
    fn new(workers: usize) -> Self {
        // One for each worker, and at least one more.
        let parts = (workers + 1).next_power_of_two();
        Self {
            closed: AtomicBool::new(false),
            parts: (0..parts).map(|_| Part { next: AtomicU64::new(1), tasks: Mutex::default() }).collect(),
            gate: Mutex::default(),
            drained: Condvar::new(),
        }
    }

    fn part_of(&self, id: u64) -> &Part {
        &self.parts[(id & (self.parts.len() as u64 - 1)) as usize]
    }

    /// A number for a new task, of part `part`.
    fn next_id(&self, part: usize) -> u64 {
        let count = self.parts[part].next.fetch_add(1, Ordering::Relaxed);
        (count << self.parts.len().trailing_zeros()) | part as u64
    }

    /// One part after the other: exact whenever nothing is spawned and nothing ends meanwhile.
    fn len(&self) -> usize {
        self.parts.iter().map(|part| lock(&part.tasks).len()).sum()
    }
}

struct Entry {
    abort: AbortHandle,
    /// Blocking work that a shutdown must not cancel.
    mandatory: bool,
}

impl Executor {
    pub(crate) fn new(flavor: Flavor, workers: usize, max_blocking: Option<usize>) -> io::Result<Arc<Self>> {
        if workers > MAX_WORKERS {
            return Err(io::Error::new(io::ErrorKind::InvalidInput, format!("at most {MAX_WORKERS} worker threads")));
        }
        let lanes = if flavor == Flavor::Pool { workers } else { 0 };
        let reactors = Reactors::new(lanes)?;
        static RUNTIMES: AtomicU64 = AtomicU64::new(1);
        let this = Arc::new_cyclic(|me| Self {
            me: me.clone(),
            runtime: RUNTIMES.fetch_add(1, Ordering::Relaxed),
            flavor,
            workers,
            max_blocking: max_blocking.unwrap_or(DEFAULT_BLOCKING_THREADS),
            shutdown: CancellationToken::new(),
            reactors: reactors.clone(),
            blocking_pool: OnceLock::new(),
            // A current-thread runtime has the inject queue alone.
            queues: Queues::new(lanes, reactors.clone()),
            lent: AtomicUsize::new(0),
            threads: Threads::default(),
            drivers: Mutex::default(),
            pinned: (0..workers).map(|_| Pinned::default()).collect(),
            next_pinned: AtomicUsize::new(0),
            live: Live::new(workers),
        });
        if flavor == Flavor::Pool {
            // Started now, so that a system that refuses threads is an error here and not a surprise later.
            let _ = this.blocking_pool.set(this.build_blocking_pool()?);
            for index in 0..workers {
                let started = this.start_thread(format!("snap-worker-{index}"), move |this| this.run_worker(index));
                if let Err(error) = started {
                    // Those that did start leave.
                    drop(this.queues.close());
                    return Err(error);
                }
            }
        }
        Ok(this)
    }

    fn build_blocking_pool(&self) -> io::Result<BlockingPool<BlockingJob>> {
        BlockingPool::start(Config {
            core_threads: 1,
            max_threads: self.max_blocking,
            keep_alive: Some(BLOCKING_KEEP_ALIVE),
            thread_name: "snap-blocking".into(),
        })
    }

    /// The blocking pool, started if this is its first use. `None` if the system refuses the thread.
    fn blocking_pool(&self) -> Option<&BlockingPool<BlockingJob>> {
        if self.blocking_pool.get().is_none() {
            // Of two threads here at once one drops its pool again, unused.
            let _ = self.blocking_pool.set(self.build_blocking_pool().ok()?);
        }
        self.blocking_pool.get()
    }

    /// Starts a thread of the runtime's own, which the shutdown joins.
    fn start_thread(self: &Arc<Self>, name: String, run: impl FnOnce(&Arc<Self>) + Send + 'static) -> io::Result<()> {
        let this = self.clone();
        *lock(&self.threads.running) += 1;
        let started = thread::Builder::new().name(name).spawn(move || {
            let _leaves = Leaves(&this.threads);
            run(&this);
        });
        match started {
            Ok(handle) => {
                lock(&self.threads.handles).push(handle);
                Ok(())
            }
            Err(error) => {
                *lock(&self.threads.running) -= 1;
                Err(error)
            }
        }
    }

    fn arc(&self) -> Option<Arc<Self>> {
        self.me.upgrade()
    }

    pub(crate) fn workers(&self) -> usize {
        self.workers
    }

    /// Whether the shutdown has begun.
    pub(crate) fn is_closed(&self) -> bool {
        self.live.closed.load(Ordering::SeqCst)
    }

    /// Tasks and blocking calls that have not ended.
    pub(crate) fn live_tasks(&self) -> usize {
        self.live.len()
    }

    // ===== spawning =====

    /// A number for a new task, of the part of the list that belongs to this thread: its own if it is a worker or a pinned thread.
    pub(crate) fn next_id(&self) -> u64 {
        let own = context::worker().filter(|worker| worker.runtime == self.runtime && self.flavor == Flavor::Pool);
        self.live.next_id(own.map_or(self.live.parts.len() - 1, |worker| worker.index))
    }

    /// Schedules a new task, or cancels it if the shutdown has begun.
    fn launch<T>(&self, runnable: Runnable, handle: JoinHandle<T>, mandatory: bool) -> JoinHandle<T> {
        let mut tasks = lock(&self.live.part_of(handle.id()).tasks);
        // Under the lock: `close` takes it after it has set the flag, so a task that is added here is seen by the shutdown.
        if self.is_closed() {
            drop(tasks);
            drop(runnable);
            return handle;
        }
        tasks.insert(handle.id(), Entry { abort: handle.abort_handle(), mandatory });
        drop(tasks);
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
        let entry = lock(&self.live.part_of(id).tasks).remove(&id);
        drop(entry);
        // After the task is out of its part. Of the tasks that end at one time, the one that leaves its part last finds every part
        // empty here, so whoever waits is told; one that looked earlier and was not told has not begun to wait, or sees for itself
        // (`drain` looks with the gate taken).
        if self.is_closed() && self.live.len() == 0 {
            drop(lock(&self.live.gate));
            self.live.drained.notify_all();
            self.wake_drivers();
        }
    }

    // ===== workers =====

    /// The thread of worker `index`, for as long as the runtime lives.
    fn run_worker(self: &Arc<Self>, index: usize) {
        let _current = context::enter(SnapHandle::of(self.clone()));
        let _worker = context::set_worker(Some(Worker { runtime: self.runtime, index, kind: Kind::Idle, may_block: false }));
        if self.queues.take_place(index, true) {
            self.work(index, true);
        }
    }

    /// A thread of the blocking pool is worker `index`, if no thread is, until the worker's own thread wants its place back.
    fn run_in_place_of(self: &Arc<Self>, index: usize) {
        let _current = context::enter(SnapHandle::of(self.clone()));
        let _worker = context::set_worker(Some(Worker { runtime: self.runtime, index, kind: Kind::Idle, may_block: false }));
        // Not if that thread has taken it back already, or another one like this came first.
        if self.queues.take_place(index, false) {
            self.work(index, false);
        }
    }

    /// Runs tasks as worker `index`, whose place this thread has. `own`: on the worker's own thread, which stays until the queues are
    /// closed; another one also leaves when that thread wants the place.
    fn work(&self, index: usize, own: bool) {
        // Since this worker last looked for events.
        let mut tasks = 0;
        while !self.queues.is_closed() && (own || !self.queues.is_wanted(index)) {
            if let Some(task) = self.queues.find() {
                // From here until it sleeps, this thread does not see what its reactor has: somebody else is told to. Said before each
                // task, which costs a load: the place may have slept in another thread's hands meanwhile (`block_in_place`).
                self.reactors.busy(index);
                context::update_worker(|worker| worker.kind = Kind::Polls);
                if !budget::with_full(|| self.run_in_row(task)) {
                    // One of them gave the place of this thread away.
                    if !own {
                        return;
                    }
                    self.queues.take_place(index, true);
                }
                context::update_worker(|worker| worker.kind = Kind::Idle);
                tasks += 1;
                if tasks == TASKS_BETWEEN_EVENTS {
                    tasks = 0;
                    self.reactors.look(index);
                    self.share_events();
                }
            } else {
                self.sleep(index);
                tasks = 0;
            }
        }
        if self.queues.is_closed() {
            // What came to this worker after the shutdown had emptied its ring.
            drop(self.queues.empty_own());
            // Nobody has to watch its reactor for it.
            self.reactors.rest(index);
        }
        if own {
            self.queues.leave();
        } else {
            self.queues.return_place();
        }
    }

    /// After a round of events: wakes another worker if there are more tasks than one thread runs at a time.
    fn share_events(&self) {
        if self.queues.own_len() > 1 {
            self.queues.notify();
        }
    }

    /// Until there is something to do for worker `index`, which this thread is: in the poller of its reactor, where it sees its own
    /// events and timers. The one place where a worker sleeps; `Queues::wake` ends it.
    fn sleep(&self, index: usize) {
        self.queues.about_to_sleep();
        // Looked at before each wait: who gives a reason wakes the reactor after it, and a wake that came first keeps the wait from
        // happening. What the reactor finds is in this worker's ring by the time it returns.
        while self.queues.may_sleep() {
            self.reactors.sleep(index, None);
        }
        self.queues.woke_up();
        self.share_events();
    }

    /// Polls `task`, then the one it woke, and so on. `false` if one of them gave the place of this thread away.
    fn run_in_row(&self, mut task: Runnable) -> bool {
        loop {
            task.run();
            if context::worker().is_some_and(|worker| worker.kind == Kind::Lent) {
                self.lent.fetch_sub(1, Ordering::SeqCst);
                return false;
            }
            match self.queues.take_next(budget::has_remaining()) {
                Some(next) => task = next,
                None => return true,
            }
        }
    }

    /// Which worker of this runtime the thread is. `None` also inside `block_in_place`, where it may not come back soon.
    fn worker_here(&self) -> Option<(usize, Kind)> {
        let worker = context::worker()?;
        (worker.runtime == self.runtime && !worker.may_block).then_some((worker.index, worker.kind))
    }

    /// Queues `task` for whoever comes first.
    fn push_shared(&self, task: Runnable) {
        if !self.queues.push_inject(task) {
            return;
        }
        if self.flavor == Flavor::Pool {
            self.queues.notify();
        } else if self.worker_here().is_none() {
            // Else it is a task that is polled: its thread looks at the queue next.
            self.wake_driver();
        }
    }

    /// Counts one more thread that gives its place away. `false` if there are too many.
    fn lend(&self) -> bool {
        let has_room = self.lent.fetch_add(1, Ordering::SeqCst) < self.max_blocking;
        if !has_room {
            self.lent.fetch_sub(1, Ordering::SeqCst);
        }
        has_room
    }

    /// Runs `work`, which may block. If this thread is a worker it gives its place away first, for the rest of the poll.
    pub(crate) fn block_in_place<R>(&self, work: impl FnOnce() -> R) -> R {
        let Some(worker) = context::worker() else { return work() };
        if worker.runtime == self.runtime && worker.kind == Kind::Polls {
            // It would wait for as long as this thread blocks.
            if let Some(next) = self.queues.give_up_next() {
                self.push_shared(next);
            }
            let queued = self.queues.own_len() > 0;
            if !self.queues.is_closed() && self.lend() {
                if self.queues.return_place() {
                    context::update_worker(|worker| worker.kind = Kind::Lent);
                    // If the pool does not take the job, or drops it, the place waits until this poll has returned.
                    if let (Some(executor), Some(pool)) = (self.arc(), self.blocking_pool()) {
                        pool.spawn(BlockingJob::Place { executor, index: worker.index });
                    }
                } else {
                    self.lent.fetch_sub(1, Ordering::SeqCst);
                }
            }
            // Until a thread of the blocking pool is free, or for good if this thread keeps its place and blocks it, another worker
            // may take what is queued here.
            if queued {
                self.queues.notify();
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
        let reactor = state.reactor;
        drop(state);
        if let Some(reactor) = reactor {
            self.reactors.wake(reactor);
        }
        if start {
            // Its reactor first: without a poller there is no thread either.
            let started = self.reactors.pinned(index).ok().and_then(|reactor| {
                let this = self.arc()?;
                this.start_thread(format!("snap-pinned-{index}"), move |this| this.run_pinned(index, reactor)).ok()
            });
            if started.is_none() {
                // No thread: its tasks are cancelled, and the next one tries again.
                let mut state = lock(&pinned.state);
                state.started = false;
                let queue = std::mem::take(&mut state.queue);
                drop(state);
                drop(queue);
            }
        }
    }

    /// The thread of pinned tasks number `index`, which sleeps in `reactor`.
    fn run_pinned(self: &Arc<Self>, index: usize, reactor: usize) {
        let _current = context::enter(SnapHandle::of(self.clone()));
        let _worker = context::set_worker(Some(Worker { runtime: self.runtime, index, kind: Kind::Pinned, may_block: false }));
        self.reactors.enter(reactor);
        let pinned = &self.pinned[index];
        lock(&pinned.state).reactor = Some(reactor);
        let mut polls = 0_usize;
        loop {
            let mut state = lock(&pinned.state);
            if let Some(task) = state.queue.pop_front() {
                drop(state);
                budget::with_full(|| task.run());
                polls += 1;
                if polls.is_multiple_of(TASKS_BETWEEN_EVENTS) {
                    self.reactors.look(reactor);
                }
            } else if state.stop && state.tasks == 0 {
                return;
            } else {
                // Who queues a task or changes the state wakes the reactor after it.
                drop(state);
                self.reactors.sleep(reactor, None);
            }
        }
    }

    // ===== a runtime of the calling thread =====

    /// Tries to make this thread the one that runs the queue. If another one does, `parker` is woken when that ends.
    pub(crate) fn drive(&self, parker: &Parker) -> Option<Driver<'_>> {
        if self.flavor == Flavor::Pool {
            return None;
        }
        let mut drivers = lock(&self.drivers);
        if drivers.current.is_some() {
            if drivers.waiting.iter().all(|waiting| !waiting.will_wake(parker.waker())) {
                drivers.waiting.push(parker.waker().clone());
            }
            return None;
        }
        drivers.current = Some((thread::current().id(), parker.waker().clone()));
        Some(Driver(self))
    }

    pub(crate) fn is_driver(&self) -> bool {
        lock(&self.drivers).current.as_ref().is_some_and(|(thread, _)| *thread == thread::current().id())
    }

    fn wake_driver(&self) {
        let driver = lock(&self.drivers).current.as_ref().map(|(_, waker)| waker.clone());
        if let Some(driver) = driver {
            driver.wake();
        }
    }

    /// Also those that wait for their turn: one of them may be in [`drain`](Self::drain).
    fn wake_drivers(&self) {
        let waiting = std::mem::take(&mut lock(&self.drivers).waiting);
        waiting.into_iter().for_each(Waker::wake);
        self.wake_driver();
    }

    // ===== shutdown =====

    /// Refuses new work from now on. `false` if that was so already.
    pub(crate) fn close(&self) -> bool {
        if self.live.closed.swap(true, Ordering::SeqCst) {
            return false;
        }
        // A spawn that read the flag before has its part's lock: after this, every task that was let in is in the list.
        self.live.parts.iter().for_each(|part| drop(lock(&part.tasks)));
        true
    }

    /// Waits until every task has ended, at most until `deadline`. The executor is closed.
    pub(crate) fn drain(&self, deadline: Option<Instant>) -> bool {
        if self.flavor == Flavor::CurrentThread {
            return self.drain_here(deadline);
        }
        // With the gate: a task that ends after the look tells this thread only once it waits.
        let mut gate = lock(&self.live.gate);
        while self.live.len() > 0 {
            if deadline.is_some_and(|deadline| Instant::now() >= deadline) {
                return false;
            }
            gate = wait_until(&self.live.drained, gate, deadline);
        }
        true
    }

    /// As [`drain`](Self::drain), for a current-thread runtime: this thread runs the tasks, unless another one does.
    fn drain_here(&self, deadline: Option<Instant>) -> bool {
        let parker = Parker::new(&self.reactors);
        let mut driver = None;
        loop {
            if self.live_tasks() == 0 {
                return true;
            }
            if deadline.is_some_and(|deadline| Instant::now() >= deadline) {
                return false;
            }
            if driver.is_none() {
                driver = self.drive(&parker);
            }
            let more = driver.as_ref().is_some_and(|driver| driver.run_some());
            if more {
                parker.poll();
            } else if self.live_tasks() > 0 {
                // Only the thread that runs the queue polls the reactor.
                if driver.is_some() { parker.park_polling(deadline) } else { parker.park(deadline) }
            }
        }
    }

    /// Cancels what is left, and lets the threads go. The futures of idle and queued tasks are dropped on this thread, those of
    /// pinned tasks on theirs; a task that is being polled ends with its poll. Mandatory blocking work that is queued still runs.
    pub(crate) fn stop(&self, clean: bool) {
        // First, so that a task cancelled below is dropped here instead of queued.
        let queued = self.queues.close();
        let mut left: Vec<AbortHandle> = Vec::new();
        for part in &self.live.parts {
            left.extend(lock(&part.tasks).values().filter(|entry| !entry.mandatory).map(|entry| entry.abort.clone()));
        }
        left.iter().for_each(AbortHandle::abort);
        drop(queued);
        for pinned in &self.pinned {
            pinned.change(&self.reactors, |state| state.stop = true);
        }
        let wait = if clean { THREADS_LEAVE } else { Duration::ZERO };
        self.join_threads(wait);
        // Its queued mandatory jobs run, the others are dropped, which cancels their tasks; so is a job that comes later.
        if let Some(pool) = self.blocking_pool.get() {
            pool.shutdown(Some(wait));
        }
    }
}

impl Executor {
    /// Waits up to `wait` for the workers and the pinned threads to return, and joins those that did. One that is still inside a
    /// poll is left to end by itself: it finds the queues closed. The calling thread may be one of them.
    fn join_threads(&self, wait: Duration) {
        let here = thread::current().id();
        let handles = std::mem::take(&mut *lock(&self.threads.handles));
        let own = handles.iter().filter(|handle| handle.thread().id() == here).count();
        let deadline = Instant::now().checked_add(wait);
        let mut running = lock(&self.threads.running);
        while *running > own && deadline.is_some_and(|deadline| Instant::now() < deadline) {
            running = wait_until(&self.threads.left, running, deadline);
        }
        let all_left = *running <= own;
        drop(running);
        for handle in handles {
            // One that has been counted out returns in a moment.
            if handle.thread().id() != here && (all_left || handle.is_finished()) {
                let _ = handle.join();
            }
        }
    }
}

impl Pinned {
    /// Changes the state, and has its thread look at it.
    fn change(&self, reactors: &Reactors, change: impl FnOnce(&mut PinnedState)) {
        let mut state = lock(&self.state);
        change(&mut state);
        let reactor = state.reactor;
        drop(state);
        if let Some(reactor) = reactor {
            reactors.wake(reactor);
        }
    }
}

/// Tasks that any worker may run.
impl Schedule for Executor {
    fn schedule(&self, task: Runnable) {
        let left = match self.worker_here() {
            Some((_, Kind::Polls)) => self.queues.push_next(task),
            // Its event was seen by this thread, which is about to look for work.
            Some((_, Kind::Idle)) => self.queues.push_own(task, false),
            _ => Some(task),
        };
        if let Some(task) = left {
            self.push_shared(task);
        }
    }

    /// To the end of the ring, also for a task that woke itself. This thread goes there next: another one is needed only if there is more to
    /// do than this task.
    fn reschedule(&self, task: Runnable) {
        let left = match self.worker_here() {
            Some((_, Kind::Polls)) => self.queues.push_own(task, true),
            _ => Some(task),
        };
        if let Some(task) = left {
            self.push_shared(task);
        }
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
        pinned.change(&self.executor.reactors, |state| state.tasks -= 1);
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
        // Without a pool the task is dropped here, and once the pool is shut down it drops the job: either way the task is cancelled.
        let Some(pool) = executor.blocking_pool() else { return };
        pool.spawn(BlockingJob::Call { task, handle: SnapHandle::of(executor.clone()), mandatory: self.mandatory });
    }

    fn release(&self, id: u64) {
        self.executor.ended(id);
    }
}

/// What a thread of the blocking pool is given.
enum BlockingJob {
    /// A blocking call: the task itself. Dropped unrun, it cancels the task.
    Call {
        task: Runnable,
        /// The runtime the call belongs to: the current one of the thread while it runs.
        handle: SnapHandle,
        mandatory: bool,
    },
    /// To be worker `index` while the thread of that worker blocks in `block_in_place`. Dropped unrun, nothing is lost: the place
    /// is not in the job, and its own thread takes it back.
    Place { executor: Arc<Executor>, index: usize },
}

impl Job for BlockingJob {
    fn run(self) {
        match self {
            Self::Call { task, handle, .. } => {
                let _current = context::enter(handle);
                task.run();
            }
            Self::Place { executor, index } => executor.run_in_place_of(index),
        }
    }

    fn is_mandatory(&self) -> bool {
        matches!(self, Self::Call { mandatory: true, .. })
    }
}

/// This thread runs the queue of a current-thread runtime.
pub(crate) struct Driver<'a>(&'a Executor);

impl Driver<'_> {
    /// Runs tasks that are ready, a bounded number of them. Whether there are more.
    pub(crate) fn run_some(&self) -> bool {
        let _worker = context::set_worker(Some(Worker { runtime: self.0.runtime, index: 0, kind: Kind::Pinned, may_block: false }));
        for _ in 0..TASKS_BETWEEN_POLLS {
            let Some(task) = self.0.queues.pop_inject() else { return false };
            budget::with_full(|| task.run());
        }
        !self.0.queues.inject_is_empty()
    }
}

impl Drop for Driver<'_> {
    fn drop(&mut self) {
        let waiting = {
            let mut drivers = lock(&self.0.drivers);
            drivers.current = None;
            std::mem::take(&mut drivers.waiting)
        };
        waiting.into_iter().for_each(Waker::wake);
    }
}

#[cfg(test)]
impl Executor {
    /// Workers that sleep, and threads that gave their place away.
    pub(crate) fn places(&self) -> (usize, usize) {
        (self.queues.sleeping(), self.lent.load(Ordering::SeqCst))
    }
}
