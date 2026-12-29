//! Runs tasks on the task pool and blocking calls on the blocking pool.
//!
//! # Workers
//!
//! `workers` threads of the task pool, started with the first task, each take a ready task, poll it once and take the next. A task holds a
//! thread only while it is polled, so one thread serves any number of waiting tasks. Where ready tasks wait, and how workers sleep and wake
//! each other, is in `queues`. A worker without a task polls the reactor while it waits, as smol's threads do: it then runs the tasks whose
//! events it saw itself.
//!
//! A task that is woken or spawned by a task does not start on another thread at once. It is the next one of the same thread, after the poll
//! that woke it, as in tokio: what one task passes to another in several steps is then seen as a whole. If the poll wakes a second one, the
//! first goes to the queue. Only a few such tasks run in a row, on the budget of the poll they came from, so that two tasks that keep waking
//! each other do not hold up the queue.
//!
//! [`Executor::block_in_place`] gives the place of its thread to another one, which takes over the queue, and leaves after the poll.
//!
//! # Pinned tasks
//!
//! Each worker index has a thread of its own for futures that are not `Send`, started on first use: a job of the task pool that ends with
//! the runtime. Its tasks are only ever queued there. It polls the reactor while it waits, too.
//!
//! # Refused threads
//!
//! The system may refuse the pool a thread. A job of the task pool lasts as long as the runtime, so it does not wait for one of the others: the
//! tasks that need the thread are cancelled with the reason, and the next one tries again. With some of the workers the runtime goes on.
//!
//! # A runtime of the calling thread
//!
//! With [`Flavor::CurrentThread`] there are no workers: the thread in `block_on` runs the queue between the polls of its own future.

use std::collections::{HashMap, VecDeque};
use std::future::Future;
use std::io;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Condvar, Mutex, Weak};
use std::task::Waker;
use std::thread::{self, ThreadId};
use std::time::{Duration, Instant};

use adaptif_gatotkaca_snap_io::{Parker, Reactor};
use adaptif_gatotkaca_snap_task::{self as task, AbortHandle, JoinHandle, Runnable, Schedule};
use gk_snap_timer::{GlobalTimer, local};

use crate::budget;
use crate::cancellation::CancellationToken;
use crate::context::{self, Kind, Worker};
use crate::handle::SnapHandle;
use crate::pool::{Job, Pool, Refused};
use crate::queues::{Queues, Search};
use crate::sync::{lock, wait_until};

/// How many threads may be inside `block_in_place` beyond the workers, and the default limit of the blocking pool, as in tokio.
const DEFAULT_BLOCKING_THREADS: usize = 512;
/// How long a clean shutdown waits for the threads, which have nothing left to do.
const THREADS_LEAVE: Duration = Duration::from_secs(1);
/// Tasks a current-thread runtime runs before it looks at the future of `block_on` again. smol's number is 200, tokio's 61.
const TASKS_BETWEEN_POLLS: usize = 61;
/// Tasks a worker runs before it looks for events, as in smol.
const TASKS_BETWEEN_EVENTS: usize = 200;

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
    /// Polled by whoever waits, else by the admin thread.
    pub(crate) reactor: Arc<Reactor>,
    /// For timers that are not of one thread. Those are driven by the thread's `Parker`, and here after each task.
    pub(crate) timer: GlobalTimer,
    /// Of a pool runtime both have a thread from the start, so that a refused one is an error there; of a current-thread runtime from their
    /// first use.
    task_pool: Pool<RoleJob>,
    blocking_pool: Pool<Call>,
    queues: Queues,
    /// The workers have been started, and not all been refused since.
    started: AtomicBool,
    /// The workers that have no thread: all before the first task, and then those whose thread was refused.
    absent: Mutex<Vec<usize>>,
    /// Threads that gave their place away and have not left yet.
    lent: AtomicUsize,
    drivers: Mutex<Drivers>,
    pinned: Vec<Pinned>,
    next_pinned: AtomicUsize,
    next_id: AtomicU64,
    live: Mutex<Live>,
    /// Notified when the last task of a closed executor has ended.
    drained: Condvar,
}

/// What a thread of the task pool does, for as long as the runtime lives or, for a worker, until it gives its place away.
#[derive(Clone, Copy)]
enum Role {
    Worker(usize),
    Pinned(usize),
}

/// Who runs the queue of a current-thread runtime.
#[derive(Default)]
struct Drivers {
    /// The innermost of its thread, which may be in `block_on` or in a shutdown again inside of a poll.
    current: Option<(ThreadId, Waker)>,
    /// The others that would, until they do or no longer wait ([`Seat`]).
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
    /// Of its thread, once that runs.
    waker: Option<Waker>,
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
        let timer = GlobalTimer::start("snap-timer")?;
        let max_blocking = max_blocking.unwrap_or(DEFAULT_BLOCKING_THREADS);
        // Workers, pinned threads, and those that gave their place away: with room for all, no job waits behind a long one.
        let mut task_pool = Pool::new("snap-task", 2 * workers + max_blocking);
        #[cfg(test)]
        task_pool.limit_given(TASK_THREADS.get().unwrap_or(usize::MAX));
        let mut blocking_pool = Pool::new("snap-blocking", max_blocking);
        if flavor == Flavor::Pool {
            task_pool.warm_up()?;
            blocking_pool.warm_up()?;
        }
        static RUNTIMES: AtomicU64 = AtomicU64::new(1);
        Ok(Arc::new_cyclic(|me| Self {
            me: me.clone(),
            runtime: RUNTIMES.fetch_add(1, Ordering::Relaxed),
            flavor,
            workers,
            max_blocking,
            shutdown: CancellationToken::new(),
            reactor: reactor.clone(),
            timer,
            task_pool,
            blocking_pool,
            queues: Queues::new(workers),
            started: AtomicBool::new(false),
            absent: Mutex::new((0..workers).rev().collect()),
            lent: AtomicUsize::new(0),
            drivers: Mutex::default(),
            pinned: (0..workers).map(|_| Pinned::default()).collect(),
            next_pinned: AtomicUsize::new(0),
            next_id: AtomicU64::new(1),
            live: Mutex::default(),
            drained: Condvar::new(),
        }))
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
        let handle = self.launch(runnable, handle, false);
        if self.flavor == Flavor::Pool && !self.started.load(Ordering::Relaxed) {
            self.start_workers();
        }
        handle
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
            self.wake_drivers();
        }
    }

    // ===== workers =====

    /// With the first task, as in smol. Again after all of them were refused.
    #[cold]
    fn start_workers(&self) {
        if self.queues.is_closed() || self.started.swap(true, Ordering::SeqCst) {
            return;
        }
        let mut some = false;
        while let Some(index) = self.next_absent() {
            let Err(error) = self.start_role(Role::Worker(index)) else {
                some = true;
                continue;
            };
            lock(&self.absent).push(index);
            if !some {
                // In this order: who queues a task after they were taken sees that the workers have to be started.
                self.started.store(false, Ordering::SeqCst);
                self.queues.take_shared().into_iter().for_each(|task| task.refuse(error.clone()));
            }
            return;
        }
    }

    fn next_absent(&self) -> Option<usize> {
        lock(&self.absent).pop()
    }

    /// Has a thread of the task pool take `role`.
    ///
    /// # Errors
    ///
    /// The system's error if it refuses the thread. Nobody has the role then.
    fn start_role(&self, role: Role) -> Result<(), Arc<io::Error>> {
        let Some(executor) = self.arc() else { return Ok(()) };
        self.task_pool.start(RoleJob { executor, role: Some(role) }, false).map_err(|Refused { error, jobs }| {
            // Only this one: a role is queued for a thread that is idle, and never for one that has yet to start.
            jobs.into_iter().for_each(|mut job| job.role = None);
            Arc::new(error)
        })
    }

    /// The thread of `index` does not start: cancels what is queued for it, with the reason. The next task tries again.
    fn refuse_pinned(&self, index: usize, error: Option<&Arc<io::Error>>) {
        let left = {
            let mut state = lock(&self.pinned[index].state);
            state.started = false;
            std::mem::take(&mut state.queue)
        };
        for task in left {
            match error {
                Some(error) => task.refuse(error.clone()),
                None => drop(task),
            }
        }
    }

    fn run_worker(self: Arc<Self>, index: usize) {
        let _current = context::enter(SnapHandle::of(self.clone()));
        let _worker = context::set_worker(Some(Worker { runtime: self.runtime, index, kind: Kind::Idle, may_block: false }));
        let parker = Parker::new(&self.reactor);
        let mut search = Search::new(index);
        // Since this worker last looked for events.
        let mut tasks = 0;
        while !self.queues.is_closed() {
            if let Some(task) = self.queues.find(&mut search) {
                context::update_worker(|worker| worker.kind = Kind::Polls);
                if !budget::with_full(|| self.run_in_row(index, task)) {
                    return;
                }
                context::update_worker(|worker| worker.kind = Kind::Idle);
                if local::process() {
                    self.share_events(index);
                }
                tasks += 1;
                if tasks == TASKS_BETWEEN_EVENTS {
                    tasks = 0;
                    parker.poll();
                    self.share_events(index);
                }
            } else {
                self.sleep(&mut search, &parker);
                tasks = 0;
            }
        }
    }

    /// After a round of events: wakes another worker if there are more tasks than one thread runs at a time.
    fn share_events(&self, index: usize) {
        if self.queues.own_len(index) > 1 {
            self.queues.notify();
        }
    }

    /// Until there is something to do for the worker of `search`, which polls the reactor meanwhile.
    fn sleep(&self, search: &mut Search, parker: &Parker) {
        self.queues.sleep(search, parker.waker());
        loop {
            // `close` sets this and then wakes who is on the list: this worker is on it by now.
            if self.queues.is_closed() {
                return;
            }
            parker.park(None);
            if !self.queues.stays_asleep(search) {
                break;
            }
        }
        self.share_events(search.index());
    }

    /// Polls `task`, then the one it woke, and so on. `false` if one of them gave the place of this thread away.
    fn run_in_row(&self, index: usize, mut task: Runnable) -> bool {
        loop {
            task.run();
            if context::worker().is_some_and(|worker| worker.kind == Kind::Lent) {
                self.lent.fetch_sub(1, Ordering::SeqCst);
                return false;
            }
            match self.queues.take_next(index, budget::has_remaining()) {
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
        if !self.queues.push_shared(task) {
            return;
        }
        if self.flavor == Flavor::Pool {
            self.queues.notify();
        } else if !matches!(self.worker_here(), Some((_, Kind::Drives))) {
            // Else it is a task that is polled: its thread looks at the queue next. The thread of local tasks does not.
            self.wake_driver();
        }
    }

    /// Has another thread take the place of this one, which is worker `index`. `false` if there are too many, or the system refuses one.
    fn lend(&self, index: usize) -> bool {
        let lent = self.lent.fetch_add(1, Ordering::SeqCst) < self.max_blocking && self.start_role(Role::Worker(index)).is_ok();
        if !lent {
            self.lent.fetch_sub(1, Ordering::SeqCst);
        }
        lent
    }

    /// Runs `work`, which may block. If this thread is a worker it gives its place away first, for the rest of the poll.
    pub(crate) fn block_in_place<R>(&self, work: impl FnOnce() -> R) -> R {
        let Some(worker) = context::worker() else { return work() };
        // The tasks whose timers this thread drives would wait for as long, too: they are woken, and have them driven by another thread.
        let _timers = local::suspend();
        if worker.runtime == self.runtime && worker.kind == Kind::Polls {
            // It would wait for as long as this thread blocks.
            if let Some(next) = self.queues.give_up_next(worker.index) {
                self.push_shared(next);
            }
            if !self.queues.is_closed() && self.lend(worker.index) {
                context::update_worker(|worker| worker.kind = Kind::Lent);
            } else {
                // Without one more thread it keeps its place, and blocks it: another worker may take what is queued here.
                if self.queues.own_len(worker.index) > 0 {
                    self.queues.notify();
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
        let waker = state.waker.clone();
        drop(state);
        if let Some(waker) = waker {
            waker.wake();
        }
        if start && let Err(error) = self.start_role(Role::Pinned(index)) {
            self.refuse_pinned(index, Some(&error));
        }
    }

    fn run_pinned(self: Arc<Self>, index: usize) {
        let _current = context::enter(SnapHandle::of(self.clone()));
        let _worker = context::set_worker(Some(Worker { runtime: self.runtime, index, kind: Kind::Pinned, may_block: false }));
        let parker = Parker::new(&self.reactor);
        let pinned = &self.pinned[index];
        lock(&pinned.state).waker = Some(parker.waker().clone());
        let mut polls = 0_usize;
        loop {
            let mut state = lock(&pinned.state);
            if let Some(task) = state.queue.pop_front() {
                drop(state);
                budget::with_full(|| task.run());
                local::process();
                polls += 1;
                if polls.is_multiple_of(TASKS_BETWEEN_EVENTS) {
                    parker.poll();
                }
            } else if state.stop && state.tasks == 0 {
                return;
            } else {
                drop(state);
                parker.park(None);
            }
        }
    }

    // ===== a runtime of the calling thread =====

    /// Tries to make this thread the one that runs the queue. If another one does, `parker` is woken when that ends. If this one does
    /// already, further out, it does so here too: nobody else would while it waits here.
    fn drive(&self, parker: &Parker) -> Option<Driver<'_>> {
        if self.flavor == Flavor::Pool {
            return None;
        }
        let here = thread::current().id();
        let mut drivers = lock(&self.drivers);
        if drivers.current.as_ref().is_some_and(|(thread, _)| *thread != here) {
            if drivers.waiting.iter().all(|waiting| !waiting.will_wake(parker.waker())) {
                drivers.waiting.push(parker.waker().clone());
            }
            return None;
        }
        let outer = drivers.current.replace((here, parker.waker().clone()));
        Some(Driver { executor: self, outer })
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
        !std::mem::replace(&mut lock(&self.live).closed, true)
    }

    /// Waits until every task has ended, at most until `deadline`. The executor is closed.
    pub(crate) fn drain(&self, deadline: Option<Instant>) -> bool {
        if self.flavor == Flavor::CurrentThread {
            return self.drain_here(deadline);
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

    /// As [`drain`](Self::drain), for a current-thread runtime: this thread runs the tasks, unless another one does.
    fn drain_here(&self, deadline: Option<Instant>) -> bool {
        let parker = Parker::new(&self.reactor);
        let mut seat = Seat::new(self, &parker);
        loop {
            if self.live_tasks() == 0 {
                return true;
            }
            if deadline.is_some_and(|deadline| Instant::now() >= deadline) {
                return false;
            }
            if seat.run_some() {
                parker.poll();
            } else if self.live_tasks() > 0 {
                parker.park(deadline);
            }
        }
    }

    /// Cancels what is left, and lets the threads go. The futures of idle and queued tasks are dropped on this thread, those of
    /// pinned tasks on theirs; a task that is being polled ends with its poll. Mandatory blocking work that is queued still runs.
    pub(crate) fn stop(&self, clean: bool) {
        // First, so that a task cancelled below is dropped here instead of queued.
        let queued = self.queues.close();
        let left: Vec<AbortHandle> =
            lock(&self.live).tasks.values().filter(|entry| !entry.mandatory).map(|entry| entry.abort.clone()).collect();
        left.iter().for_each(AbortHandle::abort);
        drop(queued);
        for pinned in &self.pinned {
            pinned.change(|state| state.stop = true);
        }
        let wait = if clean { THREADS_LEAVE } else { Duration::ZERO };
        self.task_pool.shutdown(wait);
        self.blocking_pool.shutdown(wait);
    }
}

impl Pinned {
    /// Changes the state, and has its thread look at it.
    fn change(&self, change: impl FnOnce(&mut PinnedState)) {
        let mut state = lock(&self.state);
        change(&mut state);
        let waker = state.waker.clone();
        drop(state);
        if let Some(waker) = waker {
            waker.wake();
        }
    }
}

/// A job of the task pool.
struct RoleJob {
    executor: Arc<Executor>,
    /// `None` once a thread has it, or none will.
    role: Option<Role>,
}

impl Job for RoleJob {
    fn run(mut self) {
        let executor = &self.executor;
        match self.role.take() {
            Some(Role::Worker(index)) => executor.clone().run_worker(index),
            Some(Role::Pinned(index)) => executor.clone().run_pinned(index),
            None => {}
        }
        // A worker that gave its place away, or the runtime ends. If the system refused threads before, there is a place without one.
        while !executor.queues.is_closed()
            && let Some(index) = executor.next_absent()
        {
            executor.clone().run_worker(index);
        }
    }

    /// The futures of a pinned thread are dropped there.
    fn is_mandatory(&self) -> bool {
        true
    }
}

impl Drop for RoleJob {
    fn drop(&mut self) {
        // The pool was closed before the job ran. The tasks of a worker are dropped by `stop`.
        if let Some(Role::Pinned(index)) = self.role {
            self.executor.refuse_pinned(index, None);
        }
    }
}

/// Tasks that any worker may run.
impl Schedule for Executor {
    fn schedule(&self, task: Runnable) {
        match self.worker_here() {
            Some((index, Kind::Polls)) => {
                if self.queues.push_next(index, task) {
                    self.queues.notify();
                }
            }
            // Its event was seen by this thread, which is about to look for work.
            Some((index, Kind::Idle)) => {
                if self.queues.push_own(index, task) {
                    self.queues.wake_own(index);
                }
            }
            _ => self.push_shared(task),
        }
    }

    /// To the end of the queue, also for a task that woke itself. This thread goes there next: another one is needed only if there is more to
    /// do than this task.
    fn reschedule(&self, task: Runnable) {
        if let Some((index, Kind::Polls)) = self.worker_here() {
            let more = self.queues.own_len(index) > 0;
            self.queues.push_own(index, task);
            if more {
                self.queues.notify();
            }
        } else {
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
        pinned.change(|state| state.tasks -= 1);
        self.executor.ended(id);
    }
}

/// Blocking calls.
struct OnBlocking {
    executor: Arc<Executor>,
    mandatory: bool,
}

/// A job of the blocking pool. Dropped without being run, it cancels its task.
struct Call {
    task: Runnable,
    handle: SnapHandle,
    mandatory: bool,
}

impl Job for Call {
    fn run(self) {
        let _current = context::enter(self.handle);
        self.task.run();
    }

    fn is_mandatory(&self) -> bool {
        self.mandatory
    }
}

impl Schedule for OnBlocking {
    fn schedule(&self, task: Runnable) {
        let call = Call { task, handle: SnapHandle::of(self.executor.clone()), mandatory: self.mandatory };
        if let Err(Refused { error, jobs }) = self.executor.blocking_pool.start(call, true) {
            let error = Arc::new(error);
            jobs.into_iter().for_each(|call| call.task.refuse(error.clone()));
        }
    }

    fn release(&self, id: u64) {
        self.executor.ended(id);
    }
}

/// The place of a thread that waits for something of a runtime: if that is a current-thread one, it runs the queue meanwhile, or waits for
/// its turn to.
pub(crate) struct Seat<'a> {
    executor: &'a Executor,
    parker: &'a Parker,
    driver: Option<Driver<'a>>,
}

impl<'a> Seat<'a> {
    pub(crate) fn new(executor: &'a Executor, parker: &'a Parker) -> Self {
        Self { executor, parker, driver: executor.drive(parker) }
    }

    /// If it is this thread's turn, runs tasks that are ready, a bounded number of them. Whether there are more.
    pub(crate) fn run_some(&mut self) -> bool {
        if self.driver.is_none() {
            self.driver = self.executor.drive(self.parker);
        }
        self.driver.as_ref().is_some_and(Driver::run_some)
    }
}

impl Drop for Seat<'_> {
    fn drop(&mut self) {
        if self.driver.is_none() && self.executor.flavor == Flavor::CurrentThread {
            lock(&self.executor.drivers).waiting.retain(|waiting| !waiting.will_wake(self.parker.waker()));
        }
    }
}

/// This thread runs the queue of a current-thread runtime.
struct Driver<'a> {
    executor: &'a Executor,
    /// What `Drivers::current` was before: this same thread, further out.
    outer: Option<(ThreadId, Waker)>,
}

impl Driver<'_> {
    fn run_some(&self) -> bool {
        let executor = self.executor;
        let _worker = context::set_worker(Some(Worker { runtime: executor.runtime, index: 0, kind: Kind::Drives, may_block: false }));
        for _ in 0..TASKS_BETWEEN_POLLS {
            let Some(task) = executor.queues.pop_shared() else { return false };
            budget::with_full(|| task.run());
            local::process();
        }
        !executor.queues.shared_is_empty()
    }
}

impl Drop for Driver<'_> {
    fn drop(&mut self) {
        let waiting = {
            let mut drivers = lock(&self.executor.drivers);
            drivers.current = self.outer.take();
            // This thread goes on further out, and looks at the queue there.
            if drivers.current.is_some() {
                return;
            }
            std::mem::take(&mut drivers.waiting)
        };
        waiting.into_iter().for_each(Waker::wake);
    }
}

#[cfg(test)]
thread_local! {
    /// The most threads that the system gives to the task pool of a runtime which this thread makes.
    pub(crate) static TASK_THREADS: std::cell::Cell<Option<usize>> = const { std::cell::Cell::new(None) };
}

#[cfg(test)]
impl Executor {
    /// Workers that sleep, and threads that gave their place away.
    pub(crate) fn places(&self) -> (usize, usize) {
        (self.queues.sleeping(), self.lent.load(Ordering::SeqCst))
    }

    /// From now on the system gives neither pool more than `threads` threads.
    pub(crate) fn limit_pools(&self, threads: usize) {
        self.task_pool.limit_given(threads);
        self.blocking_pool.limit_given(threads);
    }

    /// Threads in `block_on` that would run the queue if they could.
    pub(crate) fn waiting_drivers(&self) -> usize {
        lock(&self.drivers).waiting.len()
    }
}
