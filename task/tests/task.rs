//! The states of a task. The scenarios are those of async-task's tests (basic, cancel, detached, join, panic, ready, waker_*), with
//! gates instead of sleeps, so that they are exact and Miri can run them.

#![allow(clippy::expect_used, reason = "in a test, a missing value is the failure")]

use std::cell::RefCell;
use std::collections::VecDeque;
use std::future::Future;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::pin::{Pin, pin};
use std::rc::Rc;
use std::sync::atomic::{AtomicUsize, Ordering::SeqCst};
use std::sync::mpsc::{Receiver, Sender, channel};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::task::{Context, Poll, RawWaker, RawWakerVTable, Wake, Waker};
use std::thread;

use adaptif_gatotkaca_snap_task::{JoinError, JoinHandle, Runnable, Schedule, Slot, spawn, spawn_here, spawn_local};

fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}

/// Counts what happens to one task.
#[derive(Default)]
struct Counts {
    polls: AtomicUsize,
    future_drops: AtomicUsize,
    output_drops: AtomicUsize,
    schedules: AtomicUsize,
    schedule_drops: AtomicUsize,
    releases: AtomicUsize,
}

impl Counts {
    /// `[polls, future drops, output drops, schedules, releases]`
    fn get(&self) -> [usize; 5] {
        [&self.polls, &self.future_drops, &self.output_drops, &self.schedules, &self.releases].map(|count| count.load(SeqCst))
    }

    /// The task is freed: its schedule went with it.
    fn is_freed(&self) -> bool {
        self.schedule_drops.load(SeqCst) == 1
    }
}

/// An executor that only keeps what it is given.
struct Queue {
    counts: Arc<Counts>,
    tasks: Arc<Mutex<VecDeque<Runnable>>>,
}

impl Schedule for Queue {
    fn schedule(&self, task: Runnable) {
        self.counts.schedules.fetch_add(1, SeqCst);
        lock(&self.tasks).push_back(task);
    }

    fn release(&self, id: u64) {
        assert_eq!(id, 7);
        self.counts.releases.fetch_add(1, SeqCst);
    }
}

impl Drop for Queue {
    fn drop(&mut self) {
        self.counts.schedule_drops.fetch_add(1, SeqCst);
    }
}

#[derive(Clone, Copy, PartialEq)]
enum End {
    Pending,
    Ready,
    Panic,
}

/// An output that counts its drop.
struct Output(Arc<Counts>);

impl Drop for Output {
    fn drop(&mut self) {
        self.0.output_drops.fetch_add(1, SeqCst);
    }
}

/// A future that does what it is told, and can be held inside its poll.
struct Probe {
    counts: Arc<Counts>,
    waker: Arc<Mutex<Option<Waker>>>,
    end: End,
    gate: Option<(Sender<()>, Receiver<()>)>,
    panic_in_drop: bool,
    // Miri sees a use after the drop.
    _memory: Box<u32>,
}

impl Future for Probe {
    type Output = Output;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Output> {
        self.counts.polls.fetch_add(1, SeqCst);
        *lock(&self.waker) = Some(cx.waker().clone());
        if let Some((entered, leave)) = &self.gate {
            let _ = entered.send(());
            let _ = leave.recv();
        }
        match self.end {
            End::Pending => Poll::Pending,
            End::Ready => Poll::Ready(Output(self.counts.clone())),
            End::Panic => std::panic::resume_unwind(Box::new("on purpose")),
        }
    }
}

impl Drop for Probe {
    fn drop(&mut self) {
        self.counts.future_drops.fetch_add(1, SeqCst);
        if self.panic_in_drop && !thread::panicking() {
            std::panic::resume_unwind(Box::new("in the destructor"));
        }
    }
}

/// One task under test.
struct Setup {
    counts: Arc<Counts>,
    tasks: Arc<Mutex<VecDeque<Runnable>>>,
    waker: Arc<Mutex<Option<Waker>>>,
}

impl Setup {
    fn new(end: End) -> (Self, Runnable, JoinHandle<Output>) {
        Self::with(end, None, false)
    }

    fn with(end: End, gate: Option<(Sender<()>, Receiver<()>)>, panic_in_drop: bool) -> (Self, Runnable, JoinHandle<Output>) {
        let setup = Self { counts: Arc::default(), tasks: Arc::default(), waker: Arc::default() };
        let queue = Queue { counts: setup.counts.clone(), tasks: setup.tasks.clone() };
        let probe = Probe { counts: setup.counts.clone(), waker: setup.waker.clone(), end, gate, panic_in_drop, _memory: Box::new(1) };
        let (runnable, handle) = spawn(7, probe, Arc::new(queue));
        (setup, runnable, handle)
    }

    fn next(&self) -> Option<Runnable> {
        lock(&self.tasks).pop_front()
    }

    fn waker(&self) -> Waker {
        lock(&self.waker).take().expect("the task was polled")
    }

    /// Runs `runnable` on another thread and calls `during` while its future is being polled.
    fn during_poll(end: End, during: impl FnOnce(&Self, JoinHandle<Output>)) -> Self {
        let (entered, is_entered) = channel();
        let (leave, may_leave) = channel();
        let (setup, runnable, handle) = Self::with(end, Some((entered, may_leave)), false);
        thread::scope(|scope| {
            scope.spawn(move || runnable.run());
            is_entered.recv().expect("the poll began");
            during(&setup, handle);
            leave.send(()).expect("the poll waits");
        });
        setup
    }
}

impl Drop for Setup {
    /// The probe holds its own waker, which holds the task: without this a test that leaves its task unfinished would leak it.
    fn drop(&mut self) {
        let waker = lock(&self.waker).take();
        drop(waker);
        while let Some(task) = self.next() {
            drop(task);
        }
    }
}

#[derive(Default)]
struct Wakes(AtomicUsize);

impl Wake for Wakes {
    fn wake(self: Arc<Self>) {
        self.0.fetch_add(1, SeqCst);
    }
}

fn poll_once<F: Future + Unpin>(future: &mut F) -> Poll<F::Output> {
    Pin::new(future).poll(&mut Context::from_waker(Waker::noop()))
}

fn is_cancelled<T>(joined: &Poll<Result<T, JoinError>>) -> bool {
    matches!(joined, Poll::Ready(Err(error)) if error.is_cancelled())
}

fn block_on<F: Future>(future: F) -> F::Output {
    struct Unpark(thread::Thread);
    impl Wake for Unpark {
        fn wake(self: Arc<Self>) {
            self.0.unpark();
        }
    }
    let waker = Waker::from(Arc::new(Unpark(thread::current())));
    let mut future = pin!(future);
    loop {
        if let Poll::Ready(output) = future.as_mut().poll(&mut Context::from_waker(&waker)) {
            return output;
        }
        thread::park();
    }
}

#[test]
fn a_task_runs_and_gives_its_output() {
    let (setup, runnable, mut handle) = Setup::new(End::Ready);
    assert!(poll_once(&mut handle).is_pending());
    assert!(!handle.is_finished());
    assert!(!runnable.run());
    assert!(handle.is_finished());
    let Poll::Ready(Ok(output)) = poll_once(&mut handle) else { panic!("it finished") };
    assert_eq!(setup.counts.get(), [1, 1, 0, 0, 1]);
    drop(output);
    drop(handle);
    assert_eq!(setup.counts.get(), [1, 1, 1, 0, 1]);
    drop(setup.waker());
    assert!(setup.counts.is_freed());
}

#[test]
#[should_panic(expected = "polled after completion")]
fn joining_twice_panics() {
    let (_setup, runnable, mut handle) = Setup::new(End::Ready);
    runnable.run();
    assert!(poll_once(&mut handle).is_ready());
    let _ = poll_once(&mut handle);
}

#[test]
fn dropping_the_handle_lets_the_task_run_on() {
    let (setup, runnable, handle) = Setup::new(End::Ready);
    drop(handle);
    assert_eq!(setup.counts.get(), [0, 0, 0, 0, 0]);
    runnable.run();
    // The output has no taker: it is dropped at once.
    assert_eq!(setup.counts.get(), [1, 1, 1, 0, 1]);
}

#[test]
fn dropping_the_handle_of_a_finished_task_drops_the_output() {
    let (setup, runnable, handle) = Setup::new(End::Ready);
    runnable.run();
    drop(setup.waker());
    assert_eq!(setup.counts.get(), [1, 1, 0, 0, 1]);
    drop(handle);
    assert_eq!(setup.counts.get(), [1, 1, 1, 0, 1]);
    assert!(setup.counts.is_freed());
}

#[test]
fn dropping_the_runnable_cancels_the_task() {
    let (setup, runnable, mut handle) = Setup::new(End::Ready);
    drop(runnable);
    assert_eq!(setup.counts.get(), [0, 1, 0, 0, 1]);
    assert!(handle.is_finished());
    assert!(is_cancelled(&poll_once(&mut handle)));
    drop(handle);
    assert!(setup.counts.is_freed());
}

#[test]
fn aborting_a_scheduled_task_drops_the_future_when_it_runs() {
    let (setup, runnable, mut handle) = Setup::new(End::Ready);
    handle.abort();
    handle.abort();
    assert!(!handle.is_finished());
    assert!(poll_once(&mut handle).is_pending());
    assert_eq!(setup.counts.get(), [0, 0, 0, 0, 0]);
    assert!(!runnable.run());
    assert_eq!(setup.counts.get(), [0, 1, 0, 0, 1]);
    assert!(is_cancelled(&poll_once(&mut handle)));
}

#[test]
fn aborting_an_idle_task_schedules_it_once_more() {
    let (setup, runnable, mut handle) = Setup::new(End::Pending);
    runnable.run();
    assert_eq!(setup.counts.get(), [1, 0, 0, 0, 0]);
    handle.abort();
    // The future is not dropped inside `abort`.
    assert_eq!(setup.counts.get(), [1, 0, 0, 1, 0]);
    let runnable = setup.next().expect("scheduled to be dropped");
    runnable.run();
    assert_eq!(setup.counts.get(), [1, 1, 0, 1, 1]);
    assert!(is_cancelled(&poll_once(&mut handle)));
    // Waking it now does nothing.
    setup.waker().wake();
    assert_eq!(setup.counts.get(), [1, 1, 0, 1, 1]);
    drop(handle);
    assert!(setup.counts.is_freed());
}

#[test]
fn aborting_a_finished_task_keeps_its_output() {
    let (_setup, runnable, mut handle) = Setup::new(End::Ready);
    runnable.run();
    handle.abort();
    assert!(matches!(poll_once(&mut handle), Poll::Ready(Ok(_))));
}

#[test]
fn an_abort_handle_cancels_and_does_not_keep_the_output() {
    let (setup, runnable, handle) = Setup::new(End::Pending);
    let abort = handle.abort_handle();
    let other = abort.clone();
    drop(handle);
    runnable.run();
    drop(setup.waker());
    // The abort handles still refer to it, so nothing was scheduled for cleaning up.
    assert_eq!(setup.counts.get(), [1, 0, 0, 0, 0]);
    abort.abort();
    drop(setup.next().expect("scheduled to be dropped"));
    assert_eq!(setup.counts.get(), [1, 1, 0, 1, 1]);
    assert!(other.is_finished());
    assert_eq!(other.id(), 7);
    drop((abort, other));
    assert!(setup.counts.is_freed());
}

#[test]
fn a_task_nobody_can_wake_or_await_is_dropped_by_the_executor() {
    // The handle goes first, the waker last.
    let (setup, runnable, handle) = Setup::new(End::Pending);
    drop(handle);
    runnable.run();
    assert_eq!(setup.counts.get(), [1, 0, 0, 0, 0]);
    drop(setup.waker());
    assert_eq!(setup.counts.get(), [1, 0, 0, 1, 0]);
    setup.next().expect("scheduled to be dropped").run();
    assert_eq!(setup.counts.get(), [1, 1, 0, 1, 1]);
    assert!(setup.counts.is_freed());

    // The waker goes first, the handle last.
    let (setup, runnable, handle) = Setup::new(End::Pending);
    runnable.run();
    drop(setup.waker());
    assert_eq!(setup.counts.get(), [1, 0, 0, 0, 0]);
    drop(handle);
    assert_eq!(setup.counts.get(), [1, 0, 0, 1, 0]);
    setup.next().expect("scheduled to be dropped").run();
    assert_eq!(setup.counts.get(), [1, 1, 0, 1, 1]);
    assert!(setup.counts.is_freed());
}

#[test]
fn wakes_before_the_poll_make_one_runnable() {
    let (setup, runnable, _handle) = Setup::new(End::Pending);
    runnable.run();
    let waker = setup.waker();
    let other = waker.clone();
    waker.wake_by_ref();
    waker.wake_by_ref();
    other.wake();
    assert_eq!(setup.counts.get()[3], 1);
    assert!(!setup.next().expect("woken").run());
    assert!(setup.next().is_none());
    waker.wake();
    assert_eq!(setup.counts.get()[3], 2);
    drop(setup.next());
}

#[test]
fn wakers_of_one_task_know_each_other() {
    let (setup, runnable, _handle) = Setup::new(End::Pending);
    runnable.run();
    let first = setup.waker();
    first.wake_by_ref();
    setup.next().expect("woken").run();
    assert!(first.will_wake(&setup.waker()));
}

#[test]
fn a_wake_during_the_poll_schedules_after_it() {
    let setup = Setup::during_poll(End::Pending, |setup, handle| {
        let waker = setup.waker();
        waker.wake_by_ref();
        waker.wake();
        assert_eq!(setup.counts.get(), [1, 0, 0, 0, 0]);
        drop(handle);
    });
    assert_eq!(setup.counts.get(), [1, 0, 0, 1, 0]);
    drop(setup.next().expect("scheduled after the poll"));
    assert_eq!(setup.counts.get(), [1, 1, 0, 1, 1]);
    assert!(setup.counts.is_freed());
}

#[test]
fn an_abort_during_the_poll_takes_effect_after_it() {
    for wake in [false, true] {
        let handle = Mutex::new(None);
        let setup = Setup::during_poll(End::Pending, |setup, mut joined| {
            let waker = setup.waker();
            if wake {
                waker.wake_by_ref();
            }
            joined.abort();
            waker.wake();
            assert!(poll_once(&mut joined).is_pending());
            assert_eq!(setup.counts.get(), [1, 0, 0, 0, 0]);
            *lock(&handle) = Some(joined);
        });
        assert_eq!(setup.counts.get(), [1, 1, 0, 0, 1]);
        let mut handle = lock(&handle).take().expect("kept");
        assert!(is_cancelled(&poll_once(&mut handle)));
        drop(handle);
        assert!(setup.counts.is_freed());
    }
}

#[test]
fn an_output_made_while_being_aborted_is_kept() {
    let handle = Mutex::new(None);
    let setup = Setup::during_poll(End::Ready, |_, mut joined| {
        joined.abort();
        assert!(poll_once(&mut joined).is_pending());
        *lock(&handle) = Some(joined);
    });
    let mut handle = lock(&handle).take().expect("kept");
    assert!(matches!(poll_once(&mut handle), Poll::Ready(Ok(_))));
    assert_eq!(setup.counts.get(), [1, 1, 1, 0, 1]);
}

#[test]
fn the_handle_may_go_during_the_last_poll() {
    for abort in [false, true] {
        let setup = Setup::during_poll(End::Ready, |setup, handle| {
            if abort {
                handle.abort();
            }
            drop(handle);
            drop(setup.waker());
        });
        assert_eq!(setup.counts.get(), [1, 1, 1, 0, 1]);
        assert!(setup.counts.is_freed());
    }
}

#[test]
fn the_awaiter_is_woken_when_the_task_ends() {
    for end in [End::Ready, End::Panic] {
        let wakes = Arc::new(Wakes::default());
        let (_setup, runnable, mut handle) = Setup::new(end);
        let waker = Waker::from(wakes.clone());
        assert!(Pin::new(&mut handle).poll(&mut Context::from_waker(Waker::noop())).is_pending());
        // The last waker counts.
        assert!(Pin::new(&mut handle).poll(&mut Context::from_waker(&waker)).is_pending());
        runnable.run();
        assert_eq!(wakes.0.load(SeqCst), 1);
        assert!(poll_once(&mut handle).is_ready());
    }
}

#[test]
fn a_panic_is_the_output() {
    let (setup, runnable, mut handle) = Setup::new(End::Panic);
    assert!(!runnable.run());
    assert_eq!(setup.counts.get(), [1, 1, 0, 0, 1]);
    let Poll::Ready(Err(error)) = poll_once(&mut handle) else { panic!("it panicked") };
    assert!(error.is_panic());
    assert_eq!(error.try_into_panic().ok().and_then(|payload| payload.downcast_ref::<&str>().copied()), Some("on purpose"));
}

#[test]
fn a_panic_in_the_destructor_changes_nothing() {
    let (setup, runnable, mut handle) = Setup::with(End::Ready, None, true);
    runnable.run();
    assert!(matches!(poll_once(&mut handle), Poll::Ready(Ok(_))));
    assert_eq!(setup.counts.get(), [1, 1, 1, 0, 1]);

    let (setup, runnable, mut handle) = Setup::with(End::Ready, None, true);
    drop(runnable);
    assert!(is_cancelled(&poll_once(&mut handle)));
    assert_eq!(setup.counts.get(), [0, 1, 0, 0, 1]);
}

/// A waker that panics where it is told to.
struct Panics {
    on_wake: bool,
    on_drop: bool,
}

impl Wake for Panics {
    fn wake(self: Arc<Self>) {
        self.wake_by_ref();
    }

    fn wake_by_ref(self: &Arc<Self>) {
        assert!(!self.on_wake, "on wake");
    }
}

impl Drop for Panics {
    fn drop(&mut self) {
        assert!(!self.on_drop, "on drop");
    }
}

#[test]
fn an_awaiter_that_panics_when_woken_and_when_dropped_does_not_abort() {
    let (_setup, runnable, mut handle) = Setup::new(End::Ready);
    let waker = Waker::from(Arc::new(Panics { on_wake: true, on_drop: true }));
    assert!(Pin::new(&mut handle).poll(&mut Context::from_waker(&waker)).is_pending());
    // The task has the last one now.
    drop(waker);
    runnable.run();
    assert!(poll_once(&mut handle).is_ready());
}

#[test]
fn an_awaiter_whose_waker_cannot_be_cloned_leaves_the_task_as_it_was() {
    fn vtable() -> &'static RawWakerVTable {
        static VTABLE: RawWakerVTable = RawWakerVTable::new(|_| panic!("on clone"), |_| {}, |_| {}, |_| {});
        &VTABLE
    }
    let (_setup, runnable, mut handle) = Setup::new(End::Ready);
    let wakes = Arc::new(Wakes(AtomicUsize::new(0)));
    assert!(Pin::new(&mut handle).poll(&mut Context::from_waker(&Waker::from(wakes.clone()))).is_pending());
    // SAFETY: the functions of the table touch no data.
    let waker = unsafe { Waker::from_raw(RawWaker::new(std::ptr::null(), vtable())) };
    let polled = catch_unwind(AssertUnwindSafe(|| Pin::new(&mut handle).poll(&mut Context::from_waker(&waker)).is_pending()));
    assert!(polled.is_err());
    // The one from before is still there, and is woken.
    runnable.run();
    assert_eq!(wakes.0.load(SeqCst), 1);
    assert!(poll_once(&mut handle).is_ready());
}

#[test]
fn a_panicking_awaiter_does_not_stop_the_task() {
    struct Bad;
    impl Wake for Bad {
        fn wake(self: Arc<Self>) {
            std::panic::resume_unwind(Box::new("a bad waker"));
        }
    }
    let (_setup, runnable, mut handle) = Setup::new(End::Ready);
    let waker = Waker::from(Arc::new(Bad));
    assert!(Pin::new(&mut handle).poll(&mut Context::from_waker(&waker)).is_pending());
    runnable.run();
    assert!(matches!(poll_once(&mut handle), Poll::Ready(Ok(_))));
}

/// Its tasks go to whoever holds the receiver.
struct Send1(Mutex<Sender<Runnable>>);

impl Schedule for Send1 {
    fn schedule(&self, task: Runnable) {
        let _ = lock(&self.0).send(task);
    }
}

#[test]
fn a_local_future_is_made_polled_and_dropped_on_one_thread() {
    let (sender, receiver) = channel();
    let schedule = Arc::new(Send1(Mutex::new(sender)));
    let (runnable, handle) = spawn_local(
        1,
        || {
            let here = thread::current().id();
            // `Rc` and `RefCell` make it a future that is not `Send`.
            let shared = Rc::new(RefCell::new(0));
            let mut polls = 0;
            async move {
                std::future::poll_fn(|cx| {
                    assert_eq!(thread::current().id(), here);
                    polls += 1;
                    *shared.borrow_mut() += 1;
                    cx.waker().wake_by_ref();
                    if polls == 3 { Poll::Ready(()) } else { Poll::Pending }
                })
                .await;
                *shared.borrow()
            }
        },
        schedule,
    );
    runnable.schedule();
    let worker = thread::spawn(move || receiver.into_iter().take(3).map(Runnable::run).count());
    assert!(matches!(block_on(handle), Ok(3)));
    worker.join().expect("the worker ends");
}

#[test]
fn a_local_future_is_not_touched_by_another_thread() {
    // Static: what the leaked future holds must not be a leak that Miri reports.
    static DROPS: AtomicUsize = AtomicUsize::new(0);
    struct Mine(thread::ThreadId);
    impl Drop for Mine {
        fn drop(&mut self) {
            assert_eq!(self.0, thread::current().id());
            DROPS.fetch_add(1, SeqCst);
        }
    }
    for run in [false, true] {
        let (sender, receiver) = channel();
        let mine = Mine(thread::current().id());
        let future = async move {
            let _mine = mine;
            std::future::poll_fn(|cx| {
                cx.waker().wake_by_ref();
                Poll::<()>::Pending
            })
            .await;
        };
        let (runnable, mut handle) = spawn_here(1, future, Arc::new(Send1(Mutex::new(sender))));
        runnable.run();
        let runnable: Runnable = receiver.recv().expect("woken");
        thread::spawn(move || if run { assert!(!runnable.run()) } else { drop(runnable) }).join().expect("the panic is caught");
        // Leaked rather than dropped on the wrong thread.
        assert_eq!(DROPS.load(SeqCst), 0);
        let Poll::Ready(Err(error)) = poll_once(&mut handle) else { panic!("it cannot go on") };
        assert_eq!(error.is_panic(), run);
    }
}

#[test]
fn a_local_task_may_be_cancelled_before_its_future_exists() {
    let (sender, _receiver) = channel();
    let made = Arc::new(AtomicUsize::new(0));
    let counter = made.clone();
    let make = move || {
        counter.fetch_add(1, SeqCst);
        async {}
    };
    let (runnable, mut handle) = spawn_local(1, make, Arc::new(Send1(Mutex::new(sender))));
    thread::spawn(move || drop(runnable)).join().expect("no panic: there is no future yet");
    assert!(is_cancelled(&poll_once(&mut handle)));
    assert_eq!(made.load(SeqCst), 0);
}

/// Yields `left` times.
struct Yields(usize);

impl Future for Yields {
    type Output = u64;

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<u64> {
        if self.0 == 0 {
            return Poll::Ready(1);
        }
        self.0 -= 1;
        // Another thread wakes it, often while this poll still runs.
        let waker = cx.waker().clone();
        if self.0.is_multiple_of(3) {
            thread::spawn(move || waker.wake());
        } else {
            waker.wake();
        }
        Poll::Pending
    }
}

/// Wakes, aborts, joins and drops race on several threads; every task ends exactly once.
#[test]
fn racing_wakes_aborts_and_joins_lose_no_task() {
    struct Pool {
        sender: Mutex<Sender<Runnable>>,
        released: AtomicUsize,
    }
    impl Schedule for Pool {
        fn schedule(&self, task: Runnable) {
            let _ = lock(&self.sender).send(task);
        }
        fn release(&self, _: u64) {
            self.released.fetch_add(1, SeqCst);
        }
    }
    let rounds = if cfg!(miri) { 12 } else { 3000 };
    let (sender, receiver) = channel::<Runnable>();
    let receiver = Arc::new(Mutex::new(receiver));
    let pool = Arc::new(Pool { sender: Mutex::new(sender), released: AtomicUsize::new(0) });
    for _ in 0..3 {
        let receiver = receiver.clone();
        thread::spawn(move || {
            loop {
                let next = lock(&receiver).recv();
                let Ok(task) = next else { return };
                task.run();
            }
        });
    }
    let mut finished = 0;
    for round in 0..rounds {
        let (runnable, handle) = spawn(round as u64, Yields(round % 7), pool.clone());
        let abort = handle.abort_handle();
        runnable.schedule();
        match round % 4 {
            0 => assert!(matches!(block_on(handle), Ok(1))),
            1 => {
                thread::spawn(move || abort.abort());
                match block_on(handle) {
                    Ok(output) => assert_eq!(output, 1),
                    Err(error) => assert!(error.is_cancelled()),
                }
            }
            2 => drop(handle),
            _ => {
                handle.abort();
                drop(handle);
            }
        }
        finished += 1;
    }
    while pool.released.load(SeqCst) < finished {
        thread::yield_now();
    }
    assert_eq!(pool.released.load(SeqCst), rounds);
}

#[test]
fn a_slot_keeps_one_runnable_and_cancels_it_when_dropped() {
    let slot = Slot::new();
    assert!(slot.take().is_none());
    let (first, runnable, mut first_handle) = Setup::new(End::Ready);
    assert!(slot.replace(Some(runnable)).is_none());
    let (second, runnable, mut second_handle) = Setup::new(End::Ready);
    // The one that was there comes back, and runs.
    let before = slot.replace(Some(runnable)).expect("the first");
    assert_eq!(first.counts.get(), [0, 0, 0, 0, 0]);
    before.run();
    assert!(matches!(poll_once(&mut first_handle), Poll::Ready(Ok(_))));
    // The one that is left goes with the slot.
    drop(slot);
    assert_eq!(second.counts.get(), [0, 1, 0, 0, 1]);
    assert!(is_cancelled(&poll_once(&mut second_handle)));
}

/// A worker fills and empties its slot while another thread takes what it finds, as a shutdown does: each task is polled or
/// cancelled, by one of them, once.
#[test]
fn a_slot_gives_each_runnable_to_one_thread() {
    let rounds = if cfg!(miri) { 50 } else { 5000 };
    let slot = Slot::new();
    let done = AtomicUsize::new(0);
    let mut setups = Vec::new();
    let (ran, taken) = thread::scope(|scope| {
        let thief = scope.spawn(|| {
            let mut taken = 0;
            loop {
                let done = done.load(SeqCst) == 1;
                match slot.take() {
                    Some(runnable) => {
                        drop(runnable);
                        taken += 1;
                    }
                    None if done => return taken,
                    None => thread::yield_now(),
                }
            }
        });
        let mut ran = 0;
        for _ in 0..rounds {
            let (setup, runnable, handle) = Setup::new(End::Ready);
            assert!(slot.replace(Some(runnable)).is_none());
            if let Some(runnable) = slot.take() {
                runnable.run();
                ran += 1;
            }
            setups.push((setup, handle));
        }
        done.store(1, SeqCst);
        (ran, thief.join().expect("it ends"))
    });
    assert_eq!(ran + taken, rounds);
    let sum = |which: usize| setups.iter().map(|(setup, _)| setup.counts.get()[which]).sum::<usize>();
    // Polled by the one or left unpolled by the other; each future is dropped once, and each end is told to the executor once.
    assert_eq!((sum(0), sum(1), sum(4)), (ran, rounds, rounds));
}
