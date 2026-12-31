//! The timers of everybody: a wheel on a thread of its own.

use std::io;
use std::pin::Pin;
use std::sync::{Arc, Mutex};
use std::task::{Wake, Waker};
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant};

use adaptif_gatotkaca_timers::contracts::{Deadline, TimerDrive, Timers};
use adaptif_gatotkaca_timers::{Timer, TimerHandle, TimerWheel};

use super::{local, watch::Watch};
use crate::lock;
use crate::poller::{Poller, Waiter};

/// A [`TimerWheel`] with a thread that drives it. Dropping it [stops](Self::stop) it.
///
/// The thread sleeps in a poller of its own until the first timer is due, and is woken when an earlier one is set. Whatever else the program does,
/// timers fire in time; but each costs a hop from that thread to the one that runs the task.
///
/// It also fires the local timers made for it that their own thread has not fired about 2 ms after their time, as that computes or blocks.
#[derive(Debug)]
pub struct GlobalTimer {
    wheel: TimerWheel,
    handle: TimerHandle,
    /// The wheels of other threads that the thread of this one looks after.
    watch: Arc<Watch>,
    /// `None` once it was joined.
    thread: Mutex<Option<JoinHandle<()>>>,
}

/// Ends the wait of the thread, also one that has not begun.
struct EndWait(Poller);

impl Wake for EndWait {
    fn wake(self: Arc<Self>) {
        self.wake_by_ref();
    }

    fn wake_by_ref(self: &Arc<Self>) {
        // It fails only if the system is out of resources; the thread then hears of the timer after its present wait.
        let _ = self.0.notify();
    }
}

impl GlobalTimer {
    /// Starts the thread, under this name.
    ///
    /// # Errors
    ///
    /// The system's error if it refuses the thread or the poller.
    pub fn start(name: &str) -> io::Result<Self> {
        let (poller, waiter) = Poller::new()?;
        let waker = Waker::from(Arc::new(EndWait(poller)));
        let wheel = TimerWheel::new(Instant::now());
        let watch = Arc::new(Watch::new(waker.clone()));
        let thread = thread::Builder::new().name(name.into()).spawn({
            let (handle, watch) = (wheel.handle(), watch.clone());
            move || run(&handle, &watch, &waker, waiter)
        })?;
        Ok(Self { handle: wheel.handle(), wheel, watch, thread: Mutex::new(Some(thread)) })
    }

    /// The wheel, for timers of whoever has this: from any thread, and of any runtime. It does not keep the thread running.
    pub fn handle(&self) -> &TimerHandle {
        &self.handle
    }

    /// [`local::settle`], for a timer whose thread this one looks after: if it does not come back in time, the timer is fired here, some milliseconds late.
    pub fn settle(&self, timer: Pin<&mut Timer<TimerHandle>>) {
        local::settle_watched(timer, &self.handle, Some(&self.watch));
    }

    /// Wakes every task that waits for a timer, which finds [`TimerError::Stopped`](super::shared::contracts::TimerError::Stopped), and waits until the thread has
    /// ended.
    pub fn stop(&self) {
        // It wakes the thread as well. An error says that wakers panicked, of which the panic hook has told; all others were woken.
        let _ = self.wheel.stop();
        let thread = lock(&self.thread).take();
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

/// Makes global timers.
impl Timers for GlobalTimer {
    type Timer = Timer<TimerHandle>;

    fn timer(&self, end: Deadline) -> Self::Timer {
        self.handle.timer(end)
    }
}

fn run(wheel: &TimerHandle, watch: &Watch, waker: &Waker, mut waiter: Waiter) {
    while !wheel.is_stopped() {
        // A timer that is set from here on ends the wait, also if that has not begun. An error says that wakers panicked, of which the panic
        // hook has told; the timers of the others go on.
        let next = wheel.poll_timers(Instant::now(), waker).unwrap_or_else(|_| wheel.next_wake());
        let next = [next, watch.until()].into_iter().flatten().min();
        let timeout = next.map(|next| next.saturating_duration_since(Instant::now()));
        if let Err(error) = waiter.wait(timeout)
            && error.kind() != io::ErrorKind::Interrupted
        {
            // It is not fatal: the timers go on. The sleep keeps an error that stays from taking a whole CPU.
            thread::sleep(Duration::from_millis(1));
        }
        watch.step_in(Instant::now());
    }
}
