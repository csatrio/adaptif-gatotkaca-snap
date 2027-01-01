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
//! The system may refuse the pool a thread, and the pool does not say so: it queues the job until one of its threads is free. That does not
//! come here, where a job lasts as long as the runtime. So each thread of the task pool takes a [`Role`] from a list of the executor, and
//! whoever adds one, or takes one, looks whether the rest still can get a thread ([`Executor::refuse_stranded`]). If not, the tasks that wait
//! for it are cancelled with the reason, and the next one tries again.
//!
//! # A runtime of the calling thread
//!
//! With [`Flavor::CurrentThread`] there are no workers: the thread in `block_on` runs the queue between the polls of its own future.

use std::collections::VecDeque;
use std::future::Future;
use std::io;
use std::sync::atomic::AtomicU64;
use std::sync::{Arc, OnceLock, Weak};
use std::task::Waker;
use std::time::Duration;

use adaptif_gatotkaca_threadpool::GkThreadPool;
use gatotkaca_snap_contracts::error::SnapError;
use gatotkaca_snap_core::task::{self as task, AbortHandle, JoinHandle, Runnable, Schedule};
use gatotkaca_snap_core::timer::{GlobalTimer, local};
use gatotkaca_snap_core::{Parker, Reactor};

use crate::budget;
use crate::cancellation::CancellationToken;
use crate::context::{self, Kind, Worker};
use crate::handle::SnapHandle;
use crate::primitives::thread::{self, ThreadId};
use crate::primitives::{AtomicBool, AtomicUsize, Condvar, HashMap, Instant, Mutex, Ordering};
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
    /// Both pools: built with a pool runtime, so that a refused thread is an error there;
    /// a current-thread runtime builds each at its first use.
    task_pool: OnceLock<GkThreadPool>,
    blocking_pool: OnceLock<GkThreadPool>,
    queues: Queues,
    /// The workers have been started, and not all been refused since.
    started: AtomicBool,
    roles: Mutex<Roles>,
    /// Threads that gave their place away and have not left yet.
    lent: AtomicUsize,
    /// Every worker gave its place away and blocks, and the system refused the threads that were to take the places. The blocking pool runs the tasks
    /// meanwhile, in [`stand_in`](Self::stand_in). Written under the lock of `roles`.
    stranded: AtomicBool,
    /// A job for that is queued, and has not begun.
    stand_in_called: AtomicBool,
    drivers: Mutex<Drivers>,
    pinned: Vec<Pinned>,
    next_pinned: AtomicUsize,
    live: Mutex<Live>,
    /// Notified when the last task of a closed executor has ended.
    drained: Condvar,
    /// As if the system refused the thread of a pool.
    pub(crate) refuses_pools: AtomicBool,
}

/// What a thread of the task pool does, for as long as the runtime lives or, for a worker, until it gives its place away.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Role {
    Worker(usize),
    Pinned(usize),
}

#[derive(Default)]
struct Roles {
    /// Without a thread so far. The pool has at least as many jobs queued, or about to be.
    waiting: VecDeque<Role>,
    /// How many threads have a role, and how many of those are workers.
    taken: usize,
    workers: usize,
    /// How many of the workers gave their places away and block now. They are back soon once they no longer do.
    away: usize,
    /// The roles of the workers have been added.
    has_workers: bool,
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
    pub(crate) fn new(flavor: Flavor, workers: usize, max_blocking: Option<usize>, timer: GlobalTimer) -> io::Result<Arc<Self>> {
        let reactor = Reactor::with_timers(timer.clone())?;
        static RUNTIMES: AtomicU64 = AtomicU64::new(1);
        let this = Arc::new_cyclic(|me| Self {
            me: me.clone(),
            runtime: RUNTIMES.fetch_add(1, Ordering::Relaxed),
            flavor,
            workers,
            max_blocking: max_blocking.unwrap_or(DEFAULT_BLOCKING_THREADS),
            shutdown: CancellationToken::new(),
            reactor: reactor.clone(),
            timer,
            task_pool: OnceLock::new(),
            blocking_pool: OnceLock::new(),
            queues: Queues::new(workers),
            started: AtomicBool::new(false),
            roles: Mutex::default(),
            lent: AtomicUsize::new(0),
            stranded: AtomicBool::new(false),
            stand_in_called: AtomicBool::new(false),
            drivers: Mutex::default(),
            pinned: (0..workers).map(|_| Pinned::default()).collect(),
            next_pinned: AtomicUsize::new(0),
            live: Mutex::default(),
            drained: Condvar::new(),
            refuses_pools: AtomicBool::new(false),
        });
        if flavor == Flavor::Pool {
            // Started now, so that a system that refuses threads is an error here and not a surprise later. The cells are new: `set` works.
            let _ = this.task_pool.set(this.build_task_pool()?);
            let _ = this.blocking_pool.set(this.build_blocking_pool()?);
        }
        Ok(this)
    }

    fn build_task_pool(&self) -> io::Result<GkThreadPool> {
        // Workers, pinned threads, and those that gave their place away. With room for all, the pool never queues a job behind a long one.
        // The caller may allow any number of blocking threads: the pool has a limit of its own.
        let most = self.workers.saturating_mul(2).saturating_add(self.max_blocking);
        let most = TASK_THREADS.get().unwrap_or(most);
        GkThreadPool::builder().core_threads(1).max_threads(most).thread_name("snap-task").build()
    }

    fn build_blocking_pool(&self) -> io::Result<GkThreadPool> {
        GkThreadPool::builder().core_threads(1).max_threads(self.max_blocking).thread_name("snap-blocking").build()
    }

    /// The pool in `cell`, started if this is its first use.
    ///
    /// # Errors
    ///
    /// The system's error if it refuses the thread.
    fn pool<'a>(
        &self,
        cell: &'a OnceLock<GkThreadPool>,
        build: fn(&Self) -> io::Result<GkThreadPool>,
    ) -> Result<&'a GkThreadPool, Arc<io::Error>> {
        if let Some(pool) = cell.get() {
            return Ok(pool);
        }
        if self.refuses_pools.load(Ordering::SeqCst) {
            // In the place of the system's.
            return Err(Arc::new(io::ErrorKind::OutOfMemory.into()));
        }
        let pool = build(self)?;
        // Of two threads here at once one drops its pool again, unused.
        Ok(cell.get_or_init(|| pool))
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
        // Of the process and not of the runtime: a set may have tasks of several.
        static TASKS: AtomicU64 = AtomicU64::new(1);
        TASKS.fetch_add(1, Ordering::Relaxed)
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
        if std::mem::replace(&mut lock(&self.roles).has_workers, true) {
            // Their roles still wait. One more job has the pool ask for a thread again.
            self.ask_for_thread();
        } else {
            (0..self.workers).for_each(|index| self.add_role(Role::Worker(index)));
        }
    }

    /// Has a thread of the task pool take `role`.
    fn add_role(&self, role: Role) {
        lock(&self.roles).waiting.push_back(role);
        self.ask_for_thread();
    }

    fn ask_for_thread(&self) {
        let Some(this) = self.arc() else { return };
        let job = RoleJob { executor: this, runs: false };
        match self.pool(&self.task_pool, Self::build_task_pool) {
            Ok(pool) => {
                drop(pool.spawn_mandatory(move || job.run()));
                self.refuse_stranded();
            }
            Err(error) => job.refuse(error),
        }
    }

    /// The next role without a thread, for this one. A worker first: without any, no task would run.
    fn take_role(&self) -> Option<Role> {
        let mut roles = lock(&self.roles);
        let first = roles.waiting.iter().position(|role| matches!(role, Role::Worker(_))).unwrap_or(0);
        let role = roles.waiting.remove(first)?;
        roles.taken += 1;
        if matches!(role, Role::Worker(_)) {
            roles.workers += 1;
            // Its first look finds what is left.
            self.stranded.store(false, Ordering::SeqCst);
        }
        Some(role)
    }

    /// This thread no longer does what `role` says: it will look for another one.
    fn leave_role(&self, role: Role) {
        let mut roles = lock(&self.roles);
        roles.taken -= 1;
        roles.workers -= usize::from(matches!(role, Role::Worker(_)));
    }

    /// Cancels the tasks whose thread the system has refused. Those of workers go to the blocking pool while all workers block in place: they may wait
    /// for such a task.
    ///
    /// The pool keeps a thread that is idle or looks for a job, and starts one more before that takes a job. So if there is none, and each
    /// thread has a role, the system refused one, and nobody will take what waits. The pool asks for a thread only when a job is added and
    /// before one is run. Both are followed by a call of this, so whoever was refused looks here, after the roles were added.
    fn refuse_stranded(&self) {
        let Some(pool) = self.task_pool.get() else { return };
        let mut stranded = Vec::new();
        let (no_worker, no_place) = {
            let mut roles = lock(&self.roles);
            let stats = pool.stats();
            if roles.waiting.is_empty() || stats.idle_threads > 0 || stats.searching_threads > 0 || stats.threads != roles.taken {
                return;
            }
            // The roles of workers stay: their tasks may be run by another one, and they are added only once.
            roles.waiting.retain(|role| match role {
                Role::Worker(_) => true,
                Role::Pinned(index) => {
                    stranded.push(*index);
                    false
                }
            });
            let no_worker = roles.workers == 0 && roles.has_workers;
            let no_place = !no_worker && roles.workers == roles.away && !roles.waiting.is_empty();
            if no_place {
                self.stranded.store(true, Ordering::SeqCst);
            }
            (no_worker, no_place)
        };
        if no_place {
            // For what is queued already. Whoever queues more from here on sees `stranded`.
            self.call_stand_in();
        }
        let error = Arc::new(io::Error::from(SnapError::NoThread));
        for index in stranded {
            self.refuse_pinned(index, Some(&error));
        }
        if no_worker {
            // In this order: who queues a task after they were taken sees that the workers have to be started.
            self.started.store(false, Ordering::SeqCst);
            self.queues.take_shared().into_iter().for_each(|task| task.refuse(error.clone()));
        }
    }

    /// Has a thread of the blocking pool, which keeps one whatever the system refuses, run what is queued.
    #[cold]
    fn call_stand_in(&self) {
        if self.stand_in_called.swap(true, Ordering::SeqCst) {
            return;
        }
        if let (Some(this), Some(pool)) = (self.arc(), self.blocking_pool.get()) {
            // Dropped if the pool is shut down: `stop` cancels the tasks.
            drop(pool.spawn(move || this.stand_in()));
        }
    }

    /// Runs tasks in the place of the workers, a bounded number of them. Then it queues behind the blocking calls: the thread may be the only one that
    /// they have, too, and the tasks may wait for them.
    fn stand_in(self: Arc<Self>) {
        // Before the look at the queues: whoever queues a task after that look calls again.
        self.stand_in_called.store(false, Ordering::SeqCst);
        let _current = context::enter(SnapHandle::of(self.clone()));
        let _worker = context::set_worker(Some(Worker { runtime: self.runtime, index: 0, kind: Kind::Drives, may_block: false }));
        for _ in 0..TASKS_BETWEEN_POLLS {
            if !self.stranded.load(Ordering::SeqCst) {
                return;
            }
            let Some(task) = self.queues.pop_any() else { return };
            budget::with_full(|| task.run());
        }
        self.call_stand_in();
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
                    // Its role is gone already.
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
        self.leave_role(Role::Worker(index));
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
                // In this order: once another thread may give its place away, `refuse_stranded` must see that this one is about to be free.
                self.leave_role(Role::Worker(index));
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
            if self.stranded.load(Ordering::SeqCst) {
                self.call_stand_in();
            }
        } else if !matches!(self.worker_here(), Some((_, Kind::Drives))) {
            // Else it is a task that is polled: its thread looks at the queue next. The thread of local tasks does not.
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
        // Without the budget of the task: another executor in there would find it used up in every poll, and ask again for ever.
        let work = || budget::without(work);
        let Some(worker) = context::worker() else { return work() };
        // The tasks whose timers this thread drives would wait for as long, too: they are woken, and have them driven by another thread.
        let _timers = local::suspend();
        let mut lent = false;
        if worker.runtime == self.runtime && worker.kind == Kind::Polls {
            // It would wait for as long as this thread blocks.
            if let Some(next) = self.queues.give_up_next(worker.index) {
                self.push_shared(next);
            }
            lent = !self.queues.is_closed() && self.lend();
            if lent {
                context::update_worker(|worker| worker.kind = Kind::Lent);
                lock(&self.roles).waiting.push_back(Role::Worker(worker.index));
            } else {
                // Without room for one more thread it keeps its place, and blocks it: another worker may take what is queued here.
                if self.queues.own_len(worker.index) > 0 {
                    self.queues.notify();
                }
            }
        }
        // Read again: it may have changed just above, and must stay changed.
        let after = context::worker();
        let goes_away = after.is_some_and(|after| after.runtime == self.runtime && after.kind == Kind::Lent && !after.may_block);
        let _away = goes_away.then(|| Away::go(self, lent));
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
        if start {
            self.add_role(Role::Pinned(index));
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
        for pool in [&self.task_pool, &self.blocking_pool].into_iter().filter_map(OnceLock::get) {
            pool.shutdown_timeout(wait);
        }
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

/// A worker that gave its place away blocks, until this is dropped.
struct Away<'a>(&'a Executor);

impl<'a> Away<'a> {
    /// With `asks` for a thread for the place that it has just given away. In the same poll again only the look is needed: all the others may be away by now.
    fn go(executor: &'a Executor, asks: bool) -> Self {
        lock(&executor.roles).away += 1;
        if asks {
            executor.ask_for_thread()
        } else {
            executor.refuse_stranded()
        }
        Self(executor)
    }
}

impl Drop for Away<'_> {
    fn drop(&mut self) {
        let mut roles = lock(&self.0.roles);
        roles.away -= 1;
        // It ends its poll and is a worker again: it runs what is queued.
        self.0.stranded.store(false, Ordering::SeqCst);
    }
}

/// A job of the task pool: takes roles until none waits. There is one for each role, or more: a refused role is gone, its job is not.
struct RoleJob {
    executor: Arc<Executor>,
    runs: bool,
}

impl RoleJob {
    fn run(mut self) {
        self.runs = true;
        let executor = &self.executor;
        while let Some(role) = executor.take_role() {
            executor.refuse_stranded();
            match role {
                // It leaves the role itself: before the thread is done, if it gave its place away.
                Role::Worker(index) => executor.clone().run_worker(index),
                Role::Pinned(index) => {
                    executor.clone().run_pinned(index);
                    executor.leave_role(role);
                }
            }
        }
    }

    /// There is no pool: only a current-thread runtime comes here, which has no workers.
    fn refuse(mut self, error: Arc<io::Error>) {
        self.runs = true;
        self.give_up_role(Some(&error));
    }

    fn give_up_role(&self, error: Option<&Arc<io::Error>>) {
        let role = lock(&self.executor.roles).waiting.pop_front();
        if let Some(Role::Pinned(index)) = role {
            self.executor.refuse_pinned(index, error);
        }
    }
}

impl Drop for RoleJob {
    fn drop(&mut self) {
        // The pool was shut down before the job ran. The tasks of a worker are dropped by `stop`.
        if !self.runs {
            self.give_up_role(None);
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

impl Schedule for OnBlocking {
    fn schedule(&self, task: Runnable) {
        let executor = &self.executor;
        let pool = match executor.pool(&executor.blocking_pool, Executor::build_blocking_pool) {
            Ok(pool) => pool,
            Err(error) => return task.refuse(error),
        };
        let handle = SnapHandle::of(executor.clone());
        let call = move || {
            let _current = context::enter(handle);
            task.run();
        };
        // Once the pool is shut down the closure is dropped, and the task with it is cancelled.
        drop(if self.mandatory { pool.spawn_mandatory(call) } else { pool.spawn(call) });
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

crate::primitives::thread_local! {
    /// The most threads of the task pools that this thread builds, as if the system refused every further one.
    static TASK_THREADS: std::cell::Cell<Option<usize>> = const { std::cell::Cell::new(None) };
}

/// As if the system refused the task pool's threads past `limit`; `None` lifts it.
pub(crate) fn refuse_threads_past(limit: Option<usize>) {
    TASK_THREADS.set(limit);
}

impl Executor {
    /// Workers that sleep, and threads that gave their place away.
    pub(crate) fn places(&self) -> (usize, usize) {
        (self.queues.sleeping(), self.lent.load(Ordering::SeqCst))
    }

    /// Threads in `block_on` that would run the queue if they could.
    pub(crate) fn waiting_drivers(&self) -> usize {
        lock(&self.drivers).waiting.len()
    }
}
