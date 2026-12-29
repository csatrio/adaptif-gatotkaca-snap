//! The wheel behind its lock, with a clock.

use std::fmt;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::ptr::NonNull;
use std::sync::atomic::{AtomicU64, Ordering::SeqCst};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::task::Waker;
use std::time::{Duration, Instant};

use crate::entry::{Entry, MAX_TICK};
use crate::watch::Watch;
use crate::wheel::Wheel;

/// Many timers, for one that waits for all of them.
///
/// It has no thread and reads no clock. Whoever waits for events does, again and again:
///
/// 1. say that it is going to wait, if its `notify` depends on that;
/// 2. wait until [`next_wake`](Self::next_wake), or until `notify` ends the wait;
/// 3. call [`process`](Self::process).
///
/// Any thread may do so, and several at once. Dropping the wheel [stops](Self::stop) it.
pub struct TimerWheel {
    pub(crate) shared: Arc<Shared>,
}

/// Names a wheel, to make [`Timer`](crate::Timer)s for it. It does not keep the wheel running.
#[derive(Clone)]
pub struct TimerHandle {
    pub(crate) shared: Arc<Shared>,
}

/// What the wheel and its timers hold together. A timer keeps it alive, since it may be linked in it.
pub(crate) struct Shared {
    /// Tick 0.
    start: Instant,
    /// No later than the expiration of any timer, or 0 without one. A timer that is set lowers it, one that goes leaves it, and `process`
    /// makes it exact. Written under the lock.
    ///
    /// `SeqCst`, for step 1 above: the one that waits writes its flag and then reads this, a timer writes this and then `notify` reads the
    /// flag. One of the two has to see the other.
    next_wake: AtomicU64,
    locked: Mutex<Locked>,
    notify: Box<dyn Fn() + Send + Sync>,
    /// The wheels of other threads that the thread of this one looks after, if it does.
    pub(crate) watch: Option<Watch>,
}

pub(crate) struct Locked {
    pub(crate) wheel: Wheel,
    pub(crate) stopped: bool,
}

/// What is left to do once the lock is released.
#[must_use]
#[derive(Default)]
pub(crate) struct After {
    /// Of a timer that fired at once.
    fired: Option<Waker>,
    /// It is now the first to expire.
    is_first: bool,
}

impl TimerWheel {
    /// A wheel without timers. Its time begins at `start`: deadlines before that have passed.
    ///
    /// `notify` is called whenever a timer is set that expires before all others: it has to end the wait of whoever waits until
    /// [`next_wake`](Self::next_wake). It is called on the thread that sets the timer, with no lock held.
    pub fn new(start: Instant, notify: impl Fn() + Send + Sync + 'static) -> Self {
        Self { shared: Arc::new(Shared::new(start, None, notify)) }
    }

    /// One whose thread looks after local wheels, too: it waits no longer than [`Shared::watches_until`], and then calls [`Shared::step_in`].
    pub(crate) fn watching(start: Instant, notify: impl Fn() + Send + Sync + 'static) -> Self {
        Self { shared: Arc::new(Shared::new(start, Some(Watch::default()), notify)) }
    }

    /// For the timers that are to be on this wheel.
    pub fn handle(&self) -> TimerHandle {
        TimerHandle { shared: self.shared.clone() }
    }

    /// When to call [`process`](Self::process) next. `None`: there is no timer. Takes no lock.
    ///
    /// It may be too early, when the first timer has gone or was moved: then `process` fires nothing, and the next answer is better.
    pub fn next_wake(&self) -> Option<Instant> {
        self.shared.next_wake()
    }

    /// Fires the timers that are due at `now`, in the order of their milliseconds, and gives `wake` the waker of each task that waits.
    ///
    /// `wake` is called with no lock held: it may wake at once, or collect. Timers that go, or are disarmed, before their turn do not fire.
    /// If nothing is due it takes no lock.
    pub fn process(&self, now: Instant, wake: impl FnMut(Waker)) {
        self.shared.process(now, wake);
    }

    /// Wakes every task that waits for a timer. It finds [`Stopped`](crate::Stopped), as does whoever polls one from now on, unless the timer
    /// had fired before.
    pub fn stop(&self) {
        self.shared.stop();
    }
}

impl Drop for TimerWheel {
    fn drop(&mut self) {
        self.stop();
    }
}

/// Wakes a task. A waker that panics harms neither the others nor the thread, as in snap's reactor; the panic hook has told of it.
pub(crate) fn wake_safely(waker: Waker) {
    let _ = catch_unwind(AssertUnwindSafe(|| waker.wake()));
}

impl Shared {
    pub(crate) fn new(start: Instant, watch: Option<Watch>, notify: impl Fn() + Send + Sync + 'static) -> Self {
        let locked = Mutex::new(Locked { wheel: Wheel::new(), stopped: false });
        Self { start, next_wake: AtomicU64::new(0), locked, notify: Box::new(notify), watch }
    }

    pub(crate) fn next_wake(&self) -> Option<Instant> {
        match self.next_wake.load(SeqCst) {
            0 => None,
            tick => self.instant_of(tick),
        }
    }

    /// `None` if the clock cannot tell it: then it never comes.
    pub(crate) fn instant_of(&self, tick: u64) -> Option<Instant> {
        self.start.checked_add(Duration::from_millis(tick))
    }

    pub(crate) fn has_timers(&self) -> bool {
        self.next_wake.load(SeqCst) != 0
    }

    pub(crate) fn process(&self, now: Instant, mut wake: impl FnMut(Waker)) {
        let now = self.tick_reached(now);
        let next = self.next_wake.load(SeqCst);
        if next == 0 || now < next {
            return;
        }
        while let Some((waker, wakes)) = self.fire_next(now) {
            match waker {
                Some(waker) if wakes => wake(waker),
                // Of a disarmed timer. Its destructor is foreign code, and the others still have to fire.
                Some(waker) => drop(catch_unwind(AssertUnwindSafe(|| drop(waker)))),
                None => {}
            }
        }
    }

    pub(crate) fn stop(&self) {
        let mut wakers = Vec::new();
        {
            let mut locked = self.lock();
            locked.stopped = true;
            // SAFETY: it is in the wheel, so it is valid, and the lock is held.
            locked.wheel.for_each(&mut |entry| wakers.extend(unsafe { entry.as_ref().take_waker() }));
        }
        wakers.into_iter().for_each(wake_safely);
    }

    pub(crate) fn is_stopped(&self) -> bool {
        self.lock().stopped
    }

    /// Ends the wait of whoever waits for this wheel.
    pub(crate) fn notify(&self) {
        (self.notify)();
    }

    pub(crate) fn lock(&self) -> MutexGuard<'_, Locked> {
        // Only cloning a waker can panic under it, before anything was changed.
        self.locked.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// The tick for a deadline, rounded up: never early.
    pub(crate) fn tick_for(&self, deadline: Instant) -> u64 {
        let since = deadline.saturating_duration_since(self.start);
        let millis = u64::from(since.subsec_nanos().div_ceil(1_000_000));
        since.as_secs().saturating_mul(1000).saturating_add(millis).min(MAX_TICK)
    }

    /// The tick that has been reached at `now`, rounded down.
    pub(crate) fn tick_reached(&self, now: Instant) -> u64 {
        let since = now.saturating_duration_since(self.start);
        since.as_secs().saturating_mul(1000).saturating_add(u64::from(since.subsec_millis())).min(MAX_TICK)
    }

    /// Registers an entry for `tick`, after taking it out of where it is.
    ///
    /// # Safety
    ///
    /// `wheel` is this one's, locked. `entry` is in it or in none, pinned, and its owner takes it out before it goes away.
    pub(crate) unsafe fn register(&self, wheel: &mut Wheel, tick: u64, entry: &Entry) -> After {
        let pointer = NonNull::from(entry);
        if entry.is_registered() {
            // SAFETY: registered, and with no other wheel, says the caller.
            unsafe { wheel.remove(pointer) };
        }
        entry.set_expiration(tick);
        // SAFETY: it is in no list now; the rest is the caller's promise.
        if !unsafe { wheel.insert(pointer) } {
            // SAFETY: the lock is held.
            return After { fired: unsafe { entry.fire() }.0, is_first: false };
        }
        // `tick` is not 0: that has passed since the beginning.
        let next = self.next_wake.load(SeqCst);
        let is_first = next == 0 || tick < next;
        if is_first {
            self.next_wake.store(tick, SeqCst);
        }
        After { fired: None, is_first }
    }

    /// Does what `register` left to do. With no lock held.
    pub(crate) fn finish(&self, after: After) {
        if after.is_first {
            self.notify();
        }
        if let Some(waker) = after.fired {
            waker.wake();
        }
    }

    /// Fires one timer that is due. One for each time the lock is taken: its waker may drop, set or disarm others, also those that are next.
    fn fire_next(&self, now: u64) -> Option<(Option<Waker>, bool)> {
        let mut locked = self.lock();
        // Another thread may have been here with a later time; and clocks have been seen to go back.
        let now = now.max(locked.wheel.elapsed());
        if let Some(entry) = locked.wheel.poll(now) {
            // SAFETY: it was in the wheel, so it is valid: its owner needs the lock, which is held, before it can go.
            return Some(unsafe { entry.as_ref().fire() });
        }
        self.next_wake.store(locked.wheel.poll_at().unwrap_or(0), SeqCst);
        None
    }
}

impl fmt::Debug for TimerWheel {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("TimerWheel").field("next_wake", &self.next_wake()).finish_non_exhaustive()
    }
}

impl fmt::Debug for TimerHandle {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("TimerHandle").finish_non_exhaustive()
    }
}
