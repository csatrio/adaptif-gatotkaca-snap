//! The threads of a runtime: a queue, and threads that take jobs from it. More threads are started while jobs find none that is idle, up to a
//! limit.
//!
//! Everything is under one lock, and nothing of the caller's runs under it: a job is run and dropped, and a thread is started, without it.
//!
//! A job that is queued has a thread that will look at the queue: one that was idle and is counted as woken, or all of them, which look after
//! the job they have. A job for which a thread has to be started is not queued but goes along with that thread. So if the system refuses it,
//! the job is still in hand, and whoever brought it hears of the error.

use std::cell::Cell;
use std::collections::VecDeque;
use std::io;
use std::panic::{AssertUnwindSafe, catch_unwind};
#[cfg(test)]
use std::sync::atomic::{AtomicUsize, Ordering::SeqCst};
use std::sync::{Arc, Condvar, Mutex, MutexGuard};
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant};

use crate::sync::{lock, wait_until};

/// How long a thread is idle beside another one that is, before it leaves.
const KEEP_ALIVE: Duration = if cfg!(test) { Duration::from_millis(50) } else { Duration::from_secs(10) };

/// What a thread runs. One that is dropped instead was cancelled.
pub(crate) trait Job: Send + 'static {
    fn run(self);

    /// Whether it runs also if a shutdown finds it in the queue.
    fn is_mandatory(&self) -> bool;
}

/// The system refused a thread, and no other one will take these jobs: the one that was brought, and if there is no thread at all, those that
/// were queued.
pub(crate) struct Refused<J> {
    pub(crate) error: io::Error,
    pub(crate) jobs: Vec<J>,
}

/// Dropping it closes it, without waiting for its threads.
pub(crate) struct Pool<J: Job>(Arc<Shared<J>>);

struct Shared<J> {
    name: &'static str,
    /// The most threads.
    most: usize,
    state: Mutex<State<J>>,
    /// Notified once for each thread that is woken, and for all at the shutdown.
    work: Condvar,
    /// Notified when the last thread has left a closed pool.
    empty: Condvar,
    /// The system gives no more threads than this.
    #[cfg(test)]
    given: AtomicUsize,
}

struct State<J> {
    queue: VecDeque<J>,
    /// Those that run or are being started.
    threads: usize,
    /// Those that wait for a job, without those that were woken for one.
    idle: usize,
    /// Woken, and not awake yet.
    woken: usize,
    /// How many were ever started, for their names.
    started: usize,
    /// Of the threads, to join them at the shutdown. One that leaves before takes its own out.
    handles: Vec<JoinHandle<()>>,
    closed: bool,
}

thread_local! {
    /// The pool this thread belongs to, by its address.
    static SERVES: Cell<usize> = const { Cell::new(0) };
}

impl<J: Job> Pool<J> {
    /// A pool that has no thread yet.
    pub(crate) fn new(name: &'static str, most: usize) -> Self {
        let state = State { queue: VecDeque::new(), threads: 0, idle: 0, woken: 0, started: 0, handles: Vec::new(), closed: false };
        Self(Arc::new(Shared {
            name,
            most: most.max(1),
            state: Mutex::new(state),
            work: Condvar::new(),
            empty: Condvar::new(),
            #[cfg(test)]
            given: AtomicUsize::new(usize::MAX),
        }))
    }

    /// Starts the first thread now, so that a system that refuses it is an error here. `&mut`: before anybody brings a job.
    ///
    /// # Errors
    ///
    /// The system's error.
    pub(crate) fn warm_up(&mut self) -> io::Result<()> {
        match self.0.grow(lock(&self.0.state), None, false) {
            Ok(()) => Ok(()),
            Err(refused) => Err(refused.error),
        }
    }

    /// Has a thread run `job`: an idle one, else a new one, else the first that has done its own. If the pool is closed the job is dropped.
    ///
    /// # Errors
    ///
    /// If the system refuses a new thread. With `may_wait` only if there is no other one, else the job is queued for them.
    pub(crate) fn start(&self, job: J, may_wait: bool) -> Result<(), Refused<J>> {
        let state = lock(&self.0.state);
        if state.closed {
            drop(state);
            drop(job);
        } else if state.idle > 0 || state.threads >= self.0.most {
            self.0.enqueue(state, job);
        } else {
            return self.0.grow(state, Some(job), may_wait);
        }
        Ok(())
    }

    /// Takes no more jobs, and cancels those that are queued and not mandatory. The threads leave after the job they have, and what is left.
    fn close(&self) {
        let mut state = lock(&self.0.state);
        state.closed = true;
        let (stay, go) = std::mem::take(&mut state.queue).into_iter().partition(Job::is_mandatory);
        state.queue = stay;
        drop(state);
        self.0.work.notify_all();
        go.into_iter().for_each(cancel);
    }

    /// Closes the pool and waits up to `limit` for its threads to end. One of them does not wait for itself.
    pub(crate) fn shutdown(&self, limit: Duration) {
        self.close();
        if limit.is_zero() || SERVES.try_with(Cell::get).is_ok_and(|pool| pool == self.0.address()) {
            return;
        }
        let deadline = Instant::now() + limit;
        let mut state = lock(&self.0.state);
        while state.threads > 0 {
            if Instant::now() >= deadline {
                return;
            }
            state = wait_until(&self.0.empty, state, Some(deadline));
        }
        let handles = std::mem::take(&mut state.handles);
        drop(state);
        for handle in handles {
            // All that is left to them are the destructors of their thread-locals. A panic is not possible before, and is told by the hook.
            let _ = handle.join();
        }
    }

    /// From now on the system gives the pool no more than `threads` threads.
    #[cfg(test)]
    pub(crate) fn limit_given(&self, threads: usize) {
        self.0.given.store(threads, SeqCst);
    }

    /// The threads that there are, and how many of them are idle.
    #[cfg(test)]
    pub(crate) fn threads(&self) -> (usize, usize) {
        let state = lock(&self.0.state);
        (state.threads, state.idle)
    }
}

impl<J: Job> Drop for Pool<J> {
    fn drop(&mut self) {
        self.close();
    }
}

impl<J: Job> Shared<J> {
    fn address(self: &Arc<Self>) -> usize {
        Arc::as_ptr(self).addr()
    }

    /// Queues `job`, for an idle thread or, if there is none, for the next one that looks. The caller knows that there is one.
    fn enqueue(&self, mut state: MutexGuard<'_, State<J>>, job: J) {
        state.queue.push_back(job);
        if state.idle > 0 {
            state.idle -= 1;
            state.woken += 1;
            drop(state);
            self.work.notify_one();
        }
    }

    /// Starts a thread, whose first job is `job`. Without one it is idle, and is counted so from now on: a job need not find it asleep.
    fn grow(self: &Arc<Self>, mut state: MutexGuard<'_, State<J>>, job: Option<J>, may_wait: bool) -> Result<(), Refused<J>> {
        state.threads += 1;
        state.idle += usize::from(job.is_none());
        let number = state.started;
        state.started += 1;
        drop(state);
        // Shared, since a thread that does not start drops what was meant for it.
        let first = Arc::new(Mutex::new(job));
        match self.start_thread(number, first.clone()) {
            Ok(handle) => {
                lock(&self.state).handles.push(handle);
                Ok(())
            }
            Err(error) => {
                let job = lock(&first).take();
                self.refused(error, job, may_wait)
            }
        }
    }

    fn start_thread(self: &Arc<Self>, number: usize, first: Arc<Mutex<Option<J>>>) -> io::Result<JoinHandle<()>> {
        #[cfg(test)]
        if lock(&self.state).threads > self.given.load(SeqCst) {
            return Err(io::Error::other("no thread for the test"));
        }
        let this = self.clone();
        thread::Builder::new().name(format!("{}-{number}", self.name)).spawn(move || this.serve(&first))
    }

    /// The thread for `job` was refused.
    #[cold]
    fn refused(&self, error: io::Error, job: Option<J>, may_wait: bool) -> Result<(), Refused<J>> {
        let mut state = lock(&self.state);
        state.threads -= 1;
        state.idle -= usize::from(job.is_none());
        if state.closed {
            let jobs = if state.threads == 0 { std::mem::take(&mut state.queue) } else { VecDeque::new() };
            drop(state);
            self.empty.notify_all();
            jobs.into_iter().chain(job).for_each(cancel);
            return Ok(());
        }
        // One may have become idle since. Without any, also those are lost that others queued because they counted this one.
        let mut jobs = match job {
            Some(job) if state.idle > 0 || may_wait && state.threads > 0 => {
                self.enqueue(state, job);
                return Ok(());
            }
            job => Vec::from_iter(job),
        };
        if state.threads == 0 {
            jobs.extend(std::mem::take(&mut state.queue));
        }
        Err(Refused { error, jobs })
    }

    /// The life of a thread.
    fn serve(self: Arc<Self>, first: &Mutex<Option<J>>) {
        SERVES.set(self.address());
        let mut job = lock(first).take();
        let mut is_idle = job.is_none();
        loop {
            if let Some(job) = job.take() {
                // A task keeps its panics to itself. This is for the rest, since others count on this thread. The payload is not dropped: that
                // may panic, too.
                if let Err(payload) = catch_unwind(AssertUnwindSafe(|| job.run())) {
                    std::mem::forget(payload);
                }
            }
            let mut state = lock(&self.state);
            if !std::mem::take(&mut is_idle) {
                job = state.queue.pop_front();
                if job.is_some() {
                    continue;
                }
                if state.closed {
                    state.threads -= 1;
                    if state.threads == 0 {
                        drop(state);
                        self.empty.notify_all();
                    }
                    return;
                }
                state.idle += 1;
            }
            if !self.rest(state) {
                return;
            }
        }
    }

    /// Waits until there may be a job, or the pool is closed. The thread is counted as idle, and no longer after. `false` if it leaves instead.
    fn rest(&self, mut state: MutexGuard<'_, State<J>>) -> bool {
        let mut waited_enough = false;
        loop {
            if state.woken > 0 {
                // Whoever woke this one took it from the idle ones.
                state.woken -= 1;
                return true;
            }
            if state.closed {
                state.idle -= 1;
                return true;
            }
            if waited_enough && state.idle > 1 {
                state.idle -= 1;
                state.threads -= 1;
                let me = thread::current().id();
                state.handles.retain(|handle| handle.thread().id() != me);
                return false;
            }
            // The only idle thread stays, and need not look at the clock: the next one does.
            let deadline = (state.idle > 1).then(|| Instant::now() + KEEP_ALIVE);
            state = wait_until(&self.work, state, deadline);
            waited_enough = deadline.is_some_and(|deadline| Instant::now() >= deadline);
        }
    }
}

/// Drops a job that was not run. A panic of what it holds does not keep the others.
fn cancel<J>(job: J) {
    if let Err(payload) = catch_unwind(AssertUnwindSafe(|| drop(job))) {
        std::mem::forget(payload);
    }
}
