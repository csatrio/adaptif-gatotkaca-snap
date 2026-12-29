//! The timers of everybody: a wheel on a thread of its own, which waits with mio.

use std::io;
use std::sync::{Mutex, PoisonError};
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant};

use mio::{Events, Poll, Token, Waker};

use crate::driver::{Shared, TimerHandle, TimerWheel, wake_safely};

/// A [`TimerWheel`] with a thread that drives it. Dropping it [stops](Self::stop) it.
///
/// The thread sleeps in mio's poll until the first timer is due, and is woken when an earlier one is set. Whatever else the program does,
/// timers fire in time; but each costs a hop from that thread to the one that runs the task.
///
/// It also fires the local timers made for it that their own thread has not fired about 2 ms after their time, as that computes or blocks.
#[derive(Debug)]
pub struct GlobalTimer {
    wheel: TimerWheel,
    /// `None` once it was joined.
    thread: Mutex<Option<JoinHandle<()>>>,
}

impl GlobalTimer {
    /// Starts the thread, under this name.
    ///
    /// # Errors
    ///
    /// The system's error if it refuses the thread or the poller.
    pub fn start(name: &str) -> io::Result<Self> {
        let poll = Poll::new()?;
        let waker = Waker::new(poll.registry(), Token(0))?;
        let wheel = TimerWheel::watching(Instant::now(), move || {
            // It fails only if the system is out of resources; the thread then hears of the timer after its present wait.
            let _ = waker.wake();
        });
        let shared = wheel.shared.clone();
        let thread = thread::Builder::new().name(name.into()).spawn(move || run(&shared, poll))?;
        Ok(Self { wheel, thread: Mutex::new(Some(thread)) })
    }

    /// For the timers that are to be here.
    pub fn handle(&self) -> TimerHandle {
        self.wheel.handle()
    }

    /// Wakes every task that waits for a timer, which finds [`Stopped`](crate::Stopped), and waits until the thread has ended.
    pub fn stop(&self) {
        self.wheel.stop();
        self.wheel.shared.notify();
        let thread = self.thread.lock().unwrap_or_else(PoisonError::into_inner).take();
        // A waker may drop the last handle of a runtime, and this with it, on the thread itself.
        if let Some(thread) = thread.filter(|thread| thread.thread().id() != thread::current().id()) {
            // It catches what a waker panics with, and has nothing else to tell.
            let _ = thread.join();
        }
    }
}

impl Drop for GlobalTimer {
    fn drop(&mut self) {
        self.stop();
    }
}

fn run(shared: &Shared, mut poll: Poll) {
    let mut events = Events::with_capacity(1);
    while !shared.is_stopped() {
        // Read after the last `process`. A timer that is set from here on wakes the poll, also if that has not begun.
        let next = [shared.next_wake(), shared.watches_until()].into_iter().flatten().min();
        let timeout = next.map(|next| next.saturating_duration_since(Instant::now()));
        if let Err(error) = poll.poll(&mut events, timeout)
            && error.kind() != io::ErrorKind::Interrupted
        {
            // It is not fatal: the timers go on. The sleep keeps an error that stays from taking a whole CPU.
            thread::sleep(Duration::from_millis(1));
        }
        let now = Instant::now();
        shared.process(now, wake_safely);
        shared.step_in(now);
    }
}
