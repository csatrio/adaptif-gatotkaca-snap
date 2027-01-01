//! The timers of everybody: a wheel on a thread of its own, which waits with mio. It is "Engine 2" of the readme of `adaptif-gatotkaca-timers`.

use std::cell::Cell;
use std::io;
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering::SeqCst};
use std::task::{Wake, Waker};
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant};

use adaptif_gatotkaca_timers::contracts::{Deadline, TimerDrive, TimerGlobal, TimerPanics, Timers};
use adaptif_gatotkaca_timers::{Timer, TimerHandle, TimerWheel};
use mio::{Events, Poll, Token};

use super::TimerScope;
use super::local;
use super::watch::{Helper, Watch};

/// A thread that drives a [`TimerWheel`]. Dropping this stops it: every task that waits for a timer is woken and finds
/// [`TimerError::Stopped`](crate::timer::shared::contracts::TimerError::Stopped), and the thread has ended.
///
/// The thread sleeps in mio's poll until the first timer is due, and is woken when an earlier one is set. Whatever else the program does,
/// timers fire in time; but each costs a hop from that thread to the one that runs the task.
///
/// It also fires the local timers made for it that their own thread has not fired about 2 ms after their time, as that computes or blocks.
#[derive(Debug)]
#[must_use = "the timers are driven only while this lives"]
pub struct TimerThread {
    timers: GlobalTimer,
    stop: Arc<AtomicBool>,
    waker: Waker,
    /// `None` once it was joined.
    thread: Option<JoinHandle<()>>,
}

/// Names a [`TimerThread`], to make timers for it. It does not keep the thread running.
#[derive(Debug, Clone)]
pub struct GlobalTimer {
    /// The wheel, and what the thread is told of those of other threads.
    watch: Arc<Watch>,
}

/// Ends the wait of the thread, also one that has not begun.
struct EndWait(mio::Waker);

impl Wake for EndWait {
    fn wake(self: Arc<Self>) {
        // It fails only if the system is out of resources; the thread then hears of the timer after its present wait.
        let _ = self.0.wake();
    }
}

thread_local! {
    /// Whether this is the thread of a [`TimerThread`].
    static KEEPS_TIME: Cell<bool> = const { Cell::new(false) };
}

/// The waker of who drives the wheel beside its thread. The wheel keeps one alone, so this wakes both.
struct WithThread {
    thread: Waker,
    driver: Waker,
}

impl Wake for WithThread {
    fn wake(self: Arc<Self>) {
        // The thread first: the other one is foreign code.
        self.thread.wake_by_ref();
        self.driver.wake_by_ref();
    }
}

impl Drop for WithThread {
    fn drop(&mut self) {
        // The thread has put its own waker in the place of this. From here on the driver would hear of nothing, so it has to ask again. One that
        // was replaced by the driver itself wakes nobody, or it would ask for ever.
        if KEEPS_TIME.get() {
            self.driver.wake_by_ref();
        }
    }
}

impl TimerThread {
    /// Starts the thread, under this name.
    ///
    /// # Errors
    ///
    /// The system's error if it refuses the thread or the poller.
    pub fn start(name: &str) -> io::Result<Self> {
        let poll = Poll::new()?;
        let waker = Waker::from(Arc::new(EndWait(mio::Waker::new(poll.registry(), Token(0))?)));
        let wheel = TimerWheel::new(Instant::now());
        let (watch, helper) = Watch::new(wheel.handle(), waker.clone());
        let timers = GlobalTimer { watch };
        let stop = Arc::new(AtomicBool::new(false));
        let thread = thread::Builder::new().name(name.into()).spawn({
            let (stop, waker) = (stop.clone(), waker.clone());
            // The thread owns the wheel: however it ends, whoever waits is told.
            move || run(&wheel, &stop, &waker, helper, poll)
        })?;
        Ok(Self { timers, stop, waker, thread: Some(thread) })
    }

    /// What makes timers for it.
    pub fn timers(&self) -> &GlobalTimer {
        &self.timers
    }
}

impl Drop for TimerThread {
    fn drop(&mut self) {
        self.stop.store(true, SeqCst);
        self.waker.wake_by_ref();
        // A waker may drop the last owner of this on the thread itself, which ends once that has returned.
        if let Some(thread) = self.thread.take().filter(|thread| thread.thread().id() != thread::current().id()) {
            // The wheel hands over what wakers panic with, so the thread has nothing to tell.
            let _ = thread.join();
        }
    }
}

impl GlobalTimer {
    /// The wheel, for timers of whoever has this: from any thread, and of any runtime. To drive it as well, use [`TimerDrive`] of this and not of the
    /// handle, whose `poll_timers` takes the place of the thread: that would not hear of an earlier timer.
    pub fn handle(&self) -> &TimerHandle {
        self.watch.global()
    }

    /// A timer for `end`, to be polled by the calling thread: a local one starts in the wheel where [`settle`](Self::settle) would put it.
    pub fn timer_in(&self, scope: TimerScope, end: Deadline) -> Timer<TimerHandle> {
        match scope {
            TimerScope::Local => Timer::new(local::with_wheel_here(&self.watch, TimerHandle::clone), end),
            TimerScope::Global => self.timer(end),
        }
    }

    /// Makes `timer` one of the calling thread, or a global one if the thread drives none ([`local::enter`]). To be called before each poll and each reset of a local
    /// timer: its task may be on another thread than the last time, and only the thread itself may set timers of its wheel.
    ///
    /// If the thread does not come back in time, the timer is fired by this one, some milliseconds late.
    pub fn settle(&self, timer: Pin<&mut Timer<TimerHandle>>) {
        let elsewhere = local::with_wheel_here(&self.watch, |here| (timer.handle() != here).then(|| here.clone()));
        if let Some(here) = elsewhere {
            timer.move_to(here);
        }
    }
}

/// Makes global timers.
impl Timers for GlobalTimer {
    type Timer = Timer<TimerHandle>;

    fn timer(&self, end: Deadline) -> Self::Timer {
        self.handle().timer(end)
    }
}

/// The thread drives them, so nobody else has to. Who does it all the same helps, and neither keeps the other from hearing of a timer. The
/// waker may be woken for nothing.
impl TimerDrive for GlobalTimer {
    fn poll_timers(&self, now: Instant, waker: &Waker) -> Result<Option<Instant>, TimerPanics> {
        let both = WithThread { thread: self.watch.thread().clone(), driver: waker.clone() };
        self.handle().poll_timers(now, &Waker::from(Arc::new(both)))
    }

    fn fire_due(&self, now: Instant) -> Result<bool, TimerPanics> {
        self.handle().fire_due(now)
    }

    fn next_wake(&self) -> Option<Instant> {
        self.handle().next_wake()
    }
}

impl TimerGlobal for GlobalTimer {}

fn run(wheel: &TimerWheel, stop: &AtomicBool, waker: &Waker, mut helper: Helper, mut poll: Poll) {
    KEEPS_TIME.set(true);
    let mut events = Events::with_capacity(1);
    while !stop.load(SeqCst) {
        // A timer that is set from here on ends the wait, also if that has not begun. An error says that wakers panicked, of which the panic
        // hook has told; the timers of the others go on.
        let next = wheel.poll_timers(Instant::now(), waker).unwrap_or_else(|_| wheel.next_wake());
        let next = [next, helper.until()].into_iter().flatten().min();
        let timeout = next.map(|next| next.saturating_duration_since(Instant::now()));
        if let Err(error) = poll.poll(&mut events, timeout)
            && error.kind() != io::ErrorKind::Interrupted
        {
            // It is not fatal: the timers go on. The sleep keeps an error that stays from taking a whole CPU.
            thread::sleep(Duration::from_millis(1));
        }
        helper.step_in(Instant::now());
    }
    // Dropping the wheel would go on with the panic of a waker. The panic hook has told of it; all others were woken.
    let _ = wheel.stop();
}
