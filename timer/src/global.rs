//! The timers of everybody: a wheel on a thread of its own, which waits with mio.

use std::fmt;
use std::io;
use std::sync::{Arc, Mutex, PoisonError};
use std::task::{Wake, Waker};
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant};

use adaptif_gatotkaca_timers::contracts::TimerDrive;
use adaptif_gatotkaca_timers::{TimerHandle as WheelHandle, TimerWheel};
use mio::{Events, Poll, Token};

use crate::watch::Watch;

/// A [`TimerWheel`] with a thread that drives it. Dropping it [stops](Self::stop) it.
///
/// The thread sleeps in mio's poll until the first timer is due, and is woken when an earlier one is set. Whatever else the program does,
/// timers fire in time; but each costs a hop from that thread to the one that runs the task.
///
/// It also fires the local timers made for it that their own thread has not fired about 2 ms after their time, as that computes or blocks.
#[derive(Debug)]
pub struct GlobalTimer {
    wheel: TimerWheel,
    handle: TimerHandle,
    /// `None` once it was joined.
    thread: Mutex<Option<JoinHandle<()>>>,
}

/// Names a [`GlobalTimer`], to make [`Timer`](crate::Timer)s for it. It does not keep it running.
///
/// One can be made of a [`TimerWheel`] that is driven in another way, too. Nobody steps in then for a thread that is late with its local timers.
#[derive(Clone)]
pub struct TimerHandle {
    pub(crate) global: Arc<Global>,
}

/// What the timers of one [`TimerHandle`] share.
pub(crate) struct Global {
    pub(crate) wheel: WheelHandle,
    /// The wheels of other threads that the thread of this one looks after, if it does.
    pub(crate) watch: Option<Arc<Watch>>,
}

/// Ends the wait of the thread, also one that has not begun.
struct EndWait(mio::Waker);

impl Wake for EndWait {
    fn wake(self: Arc<Self>) {
        self.wake_by_ref();
    }

    fn wake_by_ref(self: &Arc<Self>) {
        // It fails only if the system is out of resources; the thread then hears of the timer after its present wait.
        let _ = self.0.wake();
    }
}

impl GlobalTimer {
    /// Starts the thread, under this name.
    ///
    /// # Errors
    ///
    /// The system's error if it refuses the thread or the poller.
    pub fn start(name: &str) -> io::Result<Self> {
        let poll = Poll::new()?;
        let waker = Waker::from(Arc::new(EndWait(mio::Waker::new(poll.registry(), Token(0))?)));
        let wheel = TimerWheel::new(Instant::now());
        let watch = Arc::new(Watch::new(waker.clone()));
        let handle = TimerHandle { global: Arc::new(Global { wheel: wheel.handle(), watch: Some(watch.clone()) }) };
        let driven = wheel.handle();
        let thread = thread::Builder::new().name(name.into()).spawn(move || run(&driven, &watch, &waker, poll))?;
        Ok(Self { wheel, handle, thread: Mutex::new(Some(thread)) })
    }

    /// For the timers that are to be here.
    pub fn handle(&self) -> TimerHandle {
        self.handle.clone()
    }

    /// Wakes every task that waits for a timer, which finds [`TimerError::Stopped`](crate::TimerError::Stopped), and waits until the thread has
    /// ended.
    pub fn stop(&self) {
        // It wakes the thread as well. An error says that wakers panicked, of which the panic hook has told; all others were woken.
        let _ = self.wheel.stop();
        let thread = self.thread.lock().unwrap_or_else(PoisonError::into_inner).take();
        // A waker may drop the last handle of a runtime, and this with it, on the thread itself.
        if let Some(thread) = thread.filter(|thread| thread.thread().id() != thread::current().id()) {
            // It is returned what a waker panics with, and has nothing else to tell.
            let _ = thread.join();
        }
    }
}

impl Drop for GlobalTimer {
    fn drop(&mut self) {
        self.stop();
    }
}

impl From<&TimerWheel> for TimerHandle {
    fn from(wheel: &TimerWheel) -> Self {
        Self { global: Arc::new(Global { wheel: wheel.handle(), watch: None }) }
    }
}

impl fmt::Debug for TimerHandle {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("TimerHandle").finish_non_exhaustive()
    }
}

fn run(wheel: &WheelHandle, watch: &Watch, waker: &Waker, mut poll: Poll) {
    let mut events = Events::with_capacity(1);
    while !wheel.is_stopped() {
        // A timer that is set from here on wakes the poll, also if that has not begun. An error says that wakers panicked, of which the panic
        // hook has told; the timers of the others go on.
        let next = wheel.poll_timers(Instant::now(), waker).unwrap_or_else(|_| wheel.next_wake());
        let next = [next, watch.until()].into_iter().flatten().min();
        let timeout = next.map(|next| next.saturating_duration_since(Instant::now()));
        if let Err(error) = poll.poll(&mut events, timeout)
            && error.kind() != io::ErrorKind::Interrupted
        {
            // It is not fatal: the timers go on. The sleep keeps an error that stays from taking a whole CPU.
            thread::sleep(Duration::from_millis(1));
        }
        watch.step_in(Instant::now());
    }
}
