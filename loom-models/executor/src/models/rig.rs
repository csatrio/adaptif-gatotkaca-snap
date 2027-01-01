//! What every model needs.

use std::future::Future;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering::SeqCst};
use std::task::{Wake, Waker};

use gatotkaca_snap_core::task::{self as task, Runnable, Schedule};
use loom::sync::{Condvar, Mutex};

use crate::context;
use crate::executor::{Executor, Flavor};
use crate::handle::SnapHandle;
use crate::primitives::Instant;
use crate::queues::{Queues, Search};

/// Runs `model` once for each order, with at most `preemptions` switches that a thread did not ask for (`None`: every order). Fails if there
/// was one order only: then nothing raced.
pub(super) fn check(preemptions: Option<usize>, model: impl Fn() + Send + Sync + 'static) {
    let runs = Arc::new(AtomicUsize::new(0));
    let mut builder = loom::model::Builder::new();
    // Whatever the environment says: a run that these cut short would pass.
    builder.max_permutations = None;
    builder.max_duration = None;
    builder.checkpoint_file = None;
    builder.preemption_bound = preemptions;
    builder.check({
        let runs = runs.clone();
        move || {
            runs.fetch_add(1, SeqCst);
            model();
        }
    });
    let runs = runs.load(SeqCst);
    println!("{runs} orders");
    assert!(runs > 1, "the model had one order only");
}

/// Counts how often it is woken.
#[derive(Default)]
pub(super) struct Awaiter(AtomicUsize);

impl Wake for Awaiter {
    fn wake(self: Arc<Self>) {
        self.0.fetch_add(1, SeqCst);
    }
}

impl Awaiter {
    pub(super) fn wakes(&self) -> usize {
        self.0.load(SeqCst)
    }
}

/// What a worker sleeps on. A wake-up that is lost leaves it waiting for ever, which loom tells as a deadlock.
#[derive(Default)]
pub(super) struct Bell {
    rung: Mutex<bool>,
    changed: Condvar,
}

impl Wake for Bell {
    fn wake(self: Arc<Self>) {
        *self.rung.lock().unwrap() = true;
        self.changed.notify_one();
    }
}

impl Bell {
    pub(super) fn wait(&self) {
        let mut rung = self.rung.lock().unwrap();
        while !*rung {
            rung = self.changed.wait(rung).unwrap();
        }
        *rung = false;
    }
}

/// Counts how often it is dropped.
struct Counted(Arc<AtomicUsize>);

impl Drop for Counted {
    fn drop(&mut self) {
        self.0.fetch_add(1, SeqCst);
    }
}

/// The schedule of a task that nobody wakes: the models put its one runnable where they want it.
struct Nowhere;

impl Schedule for Nowhere {
    fn schedule(&self, _: Runnable) {
        panic!("a task of these models is not woken");
    }
}

/// Queues for some workers, and the tasks that a model makes for them.
pub(super) struct Rig {
    pub(super) queues: Queues,
    made: AtomicUsize,
    runs: Arc<AtomicUsize>,
    drops: Arc<AtomicUsize>,
}

impl Rig {
    pub(super) fn new(workers: usize) -> Arc<Self> {
        Arc::new(Self { queues: Queues::new(workers), made: AtomicUsize::new(0), runs: Arc::default(), drops: Arc::default() })
    }

    /// A task that is done with its first poll. Nobody awaits it.
    pub(super) fn task(&self) -> Runnable {
        let id = self.made.fetch_add(1, SeqCst) as u64;
        let (runs, counted) = (self.runs.clone(), Counted(self.drops.clone()));
        let future = async move {
            let _counted = counted;
            runs.fetch_add(1, SeqCst);
        };
        task::spawn(id, future, Arc::new(Nowhere)).0
    }

    pub(super) fn ran(&self) -> usize {
        self.runs.load(SeqCst)
    }

    /// A worker that has found nothing and is on the list of those that sleep, with what it keeps between two searches.
    pub(super) fn asleep(&self, index: usize, bell: &Arc<Bell>) -> Search {
        let mut search = Search::new(index);
        assert!(self.queues.find(&mut search).is_none());
        self.queues.sleep(&mut search, &Waker::from(bell.clone()));
        search
    }

    /// The side of a worker, as `Executor::run_worker` and `Executor::sleep` have it: the next task it finds, `None` once the queues are
    /// closed. With `asleep` it begins on the list of those that sleep.
    pub(super) fn work(&self, search: &mut Search, bell: &Arc<Bell>, mut asleep: bool) -> Option<Runnable> {
        let queues = &self.queues;
        loop {
            if !asleep {
                if queues.is_closed() {
                    return None;
                }
                if let Some(task) = queues.find(search) {
                    return Some(task);
                }
                queues.sleep(search, &Waker::from(bell.clone()));
            }
            asleep = false;
            loop {
                if queues.is_closed() {
                    return None;
                }
                bell.wait();
                if !queues.stays_asleep(search) {
                    break;
                }
            }
        }
    }

    /// The end of a model, once its threads are done: nothing is left in a queue, each future went once, and no worker is counted as
    /// searching, with `awake` of them awake.
    pub(super) fn end(self: Arc<Self>, awake: usize) {
        assert_eq!(self.queues.counts(), (0, awake), "nobody searches, and who does not sleep is awake");
        self.end_of_tasks();
    }

    /// The same without the count of the workers: nobody keeps it for queues that were closed.
    pub(super) fn end_of_tasks(self: Arc<Self>) {
        let this = Arc::into_inner(self).expect("the threads are done");
        assert!(this.queues.pop_any().is_none(), "no task is left in a queue");
        assert!(this.queues.give_up_next(0).is_none(), "no task is left as the next one");
        assert_eq!(this.drops.load(SeqCst), this.made.load(SeqCst), "each future is dropped once");
    }
}

/// What a task of a model waits for, and where it leaves its waker meanwhile.
#[derive(Default)]
pub(super) struct Gate {
    state: Mutex<(bool, Option<Waker>)>,
    changed: Condvar,
}

impl Gate {
    pub(super) fn open(&self) {
        self.state.lock().unwrap().0 = true;
        self.changed.notify_all();
    }

    /// Opens the gate, and wakes whoever left a waker.
    pub(super) fn open_and_wake(&self) {
        let waker = {
            let mut state = self.state.lock().unwrap();
            state.0 = true;
            state.1.take()
        };
        self.changed.notify_all();
        waker.into_iter().for_each(Waker::wake);
    }

    /// Pending until the gate is open.
    pub(super) fn poll(&self, waker: &Waker) -> std::task::Poll<()> {
        let mut state = self.state.lock().unwrap();
        if state.0 {
            return std::task::Poll::Ready(());
        }
        state.1 = Some(waker.clone());
        drop(state);
        self.changed.notify_all();
        std::task::Poll::Pending
    }

    /// The waker of the task that waits here, once it has been polled.
    pub(super) fn waker(&self) -> Waker {
        let mut state = self.state.lock().unwrap();
        loop {
            match state.1.take() {
                Some(waker) => return waker,
                None => state = self.changed.wait(state).unwrap(),
            }
        }
    }

    /// Blocks the thread until the gate is open.
    pub(super) fn pass(&self) {
        let mut state = self.state.lock().unwrap();
        while !state.0 {
            state = self.changed.wait(state).unwrap();
        }
    }
}

/// An executor, and the tasks that a model makes for it.
pub(super) struct Run {
    pub(super) executor: Arc<Executor>,
    made: AtomicUsize,
    runs: Arc<AtomicUsize>,
    drops: Arc<AtomicUsize>,
}

impl Run {
    pub(super) fn new(flavor: Flavor, workers: usize) -> Arc<Self> {
        Self::with_threads(flavor, workers, None)
    }

    /// With a task pool of at most `most` threads, as if the system refused every further one.
    pub(super) fn with_threads(flavor: Flavor, workers: usize, most: Option<usize>) -> Arc<Self> {
        // Read when the pool is built, just below. The threads of a model are one thread of the system, which is the test's own.
        crate::executor::refuse_threads_past(most);
        let executor = Executor::new(flavor, workers, Some(1), gatotkaca_snap_core::timer::GlobalTimer).unwrap();
        Arc::new(Self { executor, made: AtomicUsize::new(0), runs: Arc::default(), drops: Arc::default() })
    }

    /// A future that waits for `gate`, if there is one, and then counts that it ran.
    pub(super) fn future(&self, gate: Option<Arc<Gate>>) -> impl Future<Output = ()> + Send + 'static {
        self.made.fetch_add(1, SeqCst);
        let (runs, counted) = (self.runs.clone(), Counted(self.drops.clone()));
        async move {
            let _counted = counted;
            if let Some(gate) = gate {
                std::future::poll_fn(|cx| gate.poll(cx.waker())).await;
            }
            runs.fetch_add(1, SeqCst);
        }
    }

    /// Work for the blocking pool, which counts that it ran.
    pub(super) fn work(&self) -> impl FnOnce() + Send + 'static {
        self.made.fetch_add(1, SeqCst);
        let (runs, counted) = (self.runs.clone(), Counted(self.drops.clone()));
        move || {
            let _counted = counted;
            runs.fetch_add(1, SeqCst);
        }
    }

    pub(super) fn ran(&self) -> usize {
        self.runs.load(SeqCst)
    }

    /// As `SnapRuntime::shut_down`. With `patient` it waits for the tasks, for as long as they take; without, for no time at all.
    pub(super) fn shut_down(&self, patient: bool) {
        let executor = &self.executor;
        assert!(executor.close());
        let _current = context::enter(SnapHandle::of(executor.clone()));
        executor.reactor.refuse_registrations();
        executor.shutdown.cancel();
        let clean = executor.drain(if patient { None } else { Some(Instant::now()) });
        assert!(clean || !patient);
        executor.stop(clean);
        executor.reactor.stop();
    }

    /// The end of a model, on its own thread and after a shutdown: every thread of the pools ends, no task is left, each future went once,
    /// and nobody has the executor any more, which every task has.
    pub(super) fn end(self: Arc<Self>) {
        crate::pool::join_all();
        let this = Arc::into_inner(self).expect("the threads are done");
        assert_eq!(this.executor.live_tasks(), 0, "no task is left");
        assert_eq!(this.drops.load(SeqCst), this.made.load(SeqCst), "each future is dropped once");
        assert_eq!(Arc::strong_count(&this.executor), 1, "every task is freed");
    }
}
