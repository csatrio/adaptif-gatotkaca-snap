//! The thread pool of the models, in the place of `adaptif-gatotkaca-threadpool`: loom cannot look into its threads.
//!
//! It keeps to what that crate says of itself, as far as the executor relies on it. A job gets a thread of its own while there are fewer
//! than the most, else it waits for a thread that is done with its job. A thread that finds no job ends: the pool of the models keeps none
//! idle, so `idle_threads` and `searching_threads` are nought, and `threads` counts those that run a job. After a shutdown a job that waits
//! is dropped, or run if it is mandatory, and a new one is dropped.

use std::collections::VecDeque;
use std::io;
use std::sync::Arc;
use std::time::Duration;

use loom::sync::Mutex;
use loom::thread::JoinHandle;

type Job = Box<dyn FnOnce() + Send>;

loom::lazy_static! {
    /// Every pool of the model that runs, for its end.
    static ref POOLS: std::sync::Mutex<Vec<GkThreadPool>> = std::sync::Mutex::default();
}

/// Waits for every thread of every pool, at the end of a model: on its own thread, which is none of them. A shutdown without a time to wait
/// leaves them running, as the real one does.
pub(crate) fn join_all() {
    let pools = std::mem::take(&mut *POOLS.lock().unwrap());
    for pool in pools {
        let started = std::mem::take(&mut pool.0.state.lock().unwrap().started);
        started.into_iter().for_each(|thread| thread.join().unwrap());
    }
}

#[derive(Clone)]
pub struct GkThreadPool(Arc<Pool>);

struct Pool {
    most: usize,
    state: Mutex<State>,
}

#[derive(Default)]
struct State {
    threads: usize,
    /// With whether each is mandatory.
    queue: VecDeque<(Job, bool)>,
    started: Vec<JoinHandle<()>>,
    shut_down: bool,
}

pub struct Builder(usize);

/// In the place of the handle of a job, which the executor drops.
pub struct Spawned;

impl Drop for Spawned {
    fn drop(&mut self) {}
}

pub struct Stats {
    pub threads: usize,
    pub idle_threads: usize,
    pub searching_threads: usize,
}

impl Builder {
    pub fn core_threads(self, _: usize) -> Self {
        self
    }

    pub fn max_threads(self, most: usize) -> Self {
        Self(most)
    }

    pub fn thread_name(self, _: &str) -> Self {
        self
    }

    pub fn build(self) -> io::Result<GkThreadPool> {
        let pool = GkThreadPool(Arc::new(Pool { most: self.0, state: Mutex::default() }));
        POOLS.lock().unwrap().push(pool.clone());
        Ok(pool)
    }
}

impl GkThreadPool {
    pub fn builder() -> Builder {
        Builder(usize::MAX)
    }

    pub fn spawn(&self, job: impl FnOnce() + Send + 'static) -> Spawned {
        self.add(Box::new(job), false);
        Spawned
    }

    pub fn spawn_mandatory(&self, job: impl FnOnce() + Send + 'static) -> Spawned {
        self.add(Box::new(job), true);
        Spawned
    }

    fn add(&self, job: Job, mandatory: bool) {
        let mut state = self.0.state.lock().unwrap();
        if state.shut_down {
            drop(state);
            // The job is the user's code, and so is its destructor.
            drop(job);
        } else if state.threads < self.0.most {
            state.threads += 1;
            let pool = self.0.clone();
            state.started.push(loom::thread::spawn(move || pool.run(job)));
        } else {
            state.queue.push_back((job, mandatory));
        }
    }

    pub fn stats(&self) -> Stats {
        Stats { threads: self.0.state.lock().unwrap().threads, idle_threads: 0, searching_threads: 0 }
    }

    /// With a time to wait, joins the threads: the caller is none of them. Without, they end by themselves, and [`join_all`] waits for them.
    pub fn shutdown_timeout(&self, wait: Duration) -> bool {
        let (left, started) = {
            let mut state = self.0.state.lock().unwrap();
            state.shut_down = true;
            let started = if wait.is_zero() { Vec::new() } else { std::mem::take(&mut state.started) };
            (std::mem::take(&mut state.queue), started)
        };
        for (job, mandatory) in left {
            if mandatory {
                job();
            }
        }
        started.into_iter().for_each(|thread| thread.join().unwrap());
        true
    }
}

impl Pool {
    fn run(&self, mut job: Job) {
        loop {
            job();
            let mut state = self.state.lock().unwrap();
            match state.queue.pop_front() {
                Some((next, _)) => job = next,
                None => {
                    state.threads -= 1;
                    return;
                }
            }
        }
    }
}
