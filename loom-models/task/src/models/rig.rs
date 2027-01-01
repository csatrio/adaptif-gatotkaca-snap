//! What every model needs: a schedule that is a queue, a future that counts, a waker that counts, and the checks at the end.

use std::future::Future;
use std::pin::Pin;
use std::sync::atomic::{AtomicUsize, Ordering::SeqCst};
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll, Wake, Waker};

use loom::sync::atomic::AtomicBool;

use crate::{JoinError, JoinHandle, Runnable, Schedule};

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

/// The executor's side: keeps the runnables, in the order they came.
#[derive(Default)]
pub(super) struct Queue {
    tasks: Mutex<Vec<Runnable>>,
    released: AtomicUsize,
}

impl Schedule for Queue {
    fn schedule(&self, task: Runnable) {
        self.tasks.lock().unwrap().push(task);
    }

    fn release(&self, _: u64) {
        self.released.fetch_add(1, SeqCst);
    }
}

/// The task's own owner of the queue: loom's `Arc` takes a value that nobody else has.
struct ToQueue(Arc<Queue>);

impl Schedule for ToQueue {
    fn schedule(&self, task: Runnable) {
        self.0.schedule(task);
    }

    fn release(&self, id: u64) {
        self.0.release(id);
    }
}

/// Counts how often it is dropped.
pub(super) struct Counted(Arc<AtomicUsize>);

impl Drop for Counted {
    fn drop(&mut self) {
        // The other thread may run here: so a model sees what is said of the task before its future or its output is gone.
        loom::thread::yield_now();
        self.0.fetch_add(1, SeqCst);
    }
}

/// What the future of a model does in a poll that stays pending.
#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum Pending {
    /// Leaves its waker in the slot.
    Keeps,
    /// Wakes itself, and leaves its waker in the slot.
    WakesItself,
    /// Keeps no waker: nobody can wake it.
    Forgets,
}

/// Pending until the gate is open.
struct Gate {
    pending: Pending,
    open: loom::sync::Arc<AtomicBool>,
    slot: Arc<Mutex<Option<Waker>>>,
    outputs: Arc<AtomicUsize>,
    output_drops: Arc<AtomicUsize>,
    _counted: Counted,
}

impl Future for Gate {
    type Output = Counted;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Counted> {
        if self.open.load(loom::sync::atomic::Ordering::Acquire) {
            self.outputs.fetch_add(1, SeqCst);
            return Poll::Ready(Counted(self.output_drops.clone()));
        }
        if self.pending == Pending::WakesItself {
            cx.waker().wake_by_ref();
        }
        if self.pending != Pending::Forgets {
            *self.slot.lock().unwrap() = Some(cx.waker().clone());
        }
        Poll::Pending
    }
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

/// One task, and what the model knows of it.
pub(super) struct Rig {
    pub(super) queue: Arc<Queue>,
    pub(super) open: loom::sync::Arc<AtomicBool>,
    slot: Arc<Mutex<Option<Waker>>>,
    future_drops: Arc<AtomicUsize>,
    outputs: Arc<AtomicUsize>,
    output_drops: Arc<AtomicUsize>,
    pub(super) awaiter: Arc<Awaiter>,
}

pub(super) type Handle = JoinHandle<Counted>;

impl Rig {
    /// A task whose future is ready at once if `open`, with its first runnable and its join handle.
    pub(super) fn new(open: bool) -> (Self, Runnable, Handle) {
        Self::with(open, Pending::Keeps)
    }

    /// The same, with what its future does while the gate is closed.
    pub(super) fn with(open: bool, pending: Pending) -> (Self, Runnable, Handle) {
        let rig = Self {
            queue: Arc::default(),
            open: loom::sync::Arc::new(AtomicBool::new(open)),
            slot: Arc::default(),
            future_drops: Arc::default(),
            outputs: Arc::default(),
            output_drops: Arc::default(),
            awaiter: Arc::default(),
        };
        let future = Gate {
            pending,
            open: rig.open.clone(),
            slot: rig.slot.clone(),
            outputs: rig.outputs.clone(),
            output_drops: rig.output_drops.clone(),
            _counted: Counted(rig.future_drops.clone()),
        };
        let schedule: Arc<dyn Schedule> = Arc::new(ToQueue(rig.queue.clone()));
        let (runnable, handle) = crate::spawn(7, future, schedule);
        (rig, runnable, handle)
    }

    /// A task that was polled once and waits: with its join handle and its one waker. Nothing is scheduled.
    pub(super) fn waiting() -> (Self, Handle, Waker) {
        let (rig, runnable, handle) = Self::new(false);
        assert!(!runnable.run());
        let waker = rig.slot.lock().unwrap().take().unwrap();
        (rig, handle, waker)
    }

    pub(super) fn open(&self) {
        self.open.store(true, loom::sync::atomic::Ordering::Release);
    }

    /// The waker that the future left in its last poll.
    pub(super) fn left_waker(&self) -> Waker {
        self.take_left_waker().unwrap()
    }

    /// The same, of a task that may not have been polled.
    pub(super) fn take_left_waker(&self) -> Option<Waker> {
        self.slot.lock().unwrap().take()
    }

    pub(super) fn waker(&self) -> Waker {
        Waker::from(self.awaiter.clone())
    }

    pub(super) fn poll(&self, handle: &mut Handle) -> Poll<Result<Counted, JoinError>> {
        Pin::new(handle).poll(&mut Context::from_waker(&self.waker()))
    }

    /// Whether the future was dropped. So it is before anybody hears that the task has ended.
    pub(super) fn future_is_gone(&self) -> bool {
        self.future_drops.load(SeqCst) == 1
    }

    pub(super) fn scheduled(&self) -> usize {
        self.queue.tasks.lock().unwrap().len()
    }

    pub(super) fn pop(&self) -> Option<Runnable> {
        self.queue.tasks.lock().unwrap().pop()
    }

    /// Runs what is scheduled, until nothing is. A waker that the future left behind is dropped first.
    pub(super) fn settle(&self) {
        loop {
            drop(self.slot.lock().unwrap().take());
            let Some(task) = self.pop() else { break };
            task.run();
        }
    }

    /// The end of a model, once the task has ended and its handles are gone: the future went once, each output it made went once, the
    /// executor heard of it once, and nobody has the awaiter's waker any more. The task is freed: nobody but the rig has the
    /// queue, which each task has one owner of.
    pub(super) fn end(self) {
        self.settle();
        assert_eq!(self.future_drops.load(SeqCst), 1, "the future is dropped once");
        assert_eq!(self.output_drops.load(SeqCst), self.outputs.load(SeqCst), "each output is dropped once");
        assert_eq!(self.queue.released.load(SeqCst), 1, "the executor hears once that the future is gone");
        assert_eq!(Arc::strong_count(&self.awaiter), 1, "no waker of the awaiter is left");
        assert_eq!(Arc::strong_count(&self.queue), 1, "the task is freed");
    }
}
