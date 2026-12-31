//! The timers of one thread: a wheel of its own, driven by its polls.
//!
//! A thread that polls says so with [`enter`]. From then on it calls [`process`] whenever it has polled something, and waits no longer than
//! until [`next_wake`]. The guard has the same as [`TimerLocal`], for code that is written for any timers. Only the thread itself puts timers into its wheel, so it need not be told of an earlier one.
//!
//! A thread that does not come back in time, as it computes or blocks inside of a poll, is helped out by the threads of the
//! [`TimerThread`](crate::TimerThread)s that its timers belong to: they fire what is late.

use std::cell::RefCell;
use std::marker::PhantomData;
use std::pin::Pin;
use std::ptr;
use std::sync::{Arc, Weak};
use std::task::{Wake, Waker};
use std::time::Instant;

use adaptif_gatotkaca_timers::contracts::{Deadline, TimerDrive, TimerLocal, TimerPanics, Timers};
use adaptif_gatotkaca_timers::{Timer, TimerHandle, TimerWheel};

use crate::watch::Watch;

struct Local {
    /// How many [`LocalDriver`]s there are. Without one nobody would drive the wheel.
    drivers: usize,
    /// How many more there are that a [`Suspended`] holds back. With `drivers` it is the number of guards that live, in whatever order they go.
    suspended: usize,
    /// Made with the first timer. The thread may end with one, if a [`LocalDriver`] was leaked.
    wheel: Option<LocalWheel>,
}

/// Dropping it wakes whoever waits for a timer of it. Not while `LOCAL` is borrowed: wakers run foreign code.
struct LocalWheel {
    /// Behind an `Arc` for the watchers. It is stopped before this one goes, so none of them ever does that.
    wheel: Arc<TimerWheel>,
    /// The name of it, to compare with that of a timer.
    handle: TimerHandle,
    /// Of the timer threads that look after it.
    watchers: Vec<Weak<Watch>>,
}

impl LocalWheel {
    fn new() -> Self {
        let wheel = TimerWheel::new(Instant::now());
        // From here on `fire_due` alone is called, which leaves the waker in place. Nothing can go wrong: a new wheel has no waker to run.
        let _ = wheel.poll_timers(Instant::now(), &Waker::from(Arc::new(TellWatchers { driver: None })));
        Self { handle: wheel.handle(), wheel: Arc::new(wheel), watchers: Vec::new() }
    }

    /// Has the thread of `watch` look after it, if it does not yet.
    fn have_watched(&mut self, watch: &Arc<Watch>) {
        // First, and by the address alone: each new timer comes here, and all threads count the owners of `watch` right beside what is in it.
        if self.watchers.iter().any(|watcher| ptr::eq(watcher.as_ptr(), Arc::as_ptr(watch))) {
            return;
        }
        self.watchers.retain(|watcher| watcher.strong_count() > 0);
        self.watchers.push(Arc::downgrade(watch));
        watch.add(&self.wheel);
        // It has not heard of the timers that are there, of another runtime.
        if let Some(next) = self.wheel.next_wake() {
            watch.look_by(next);
        }
    }
}

impl Drop for LocalWheel {
    fn drop(&mut self) {
        // An error says that wakers panicked, of which the panic hook has told; all others were woken.
        let _ = self.wheel.stop();
    }
}

thread_local! {
    static LOCAL: RefCell<Local> = const { RefCell::new(Local { drivers: 0, suspended: 0, wheel: None }) };
}

/// The thread drives its own timers while it has one of these.
#[derive(Debug)]
#[must_use = "the thread drives its timers only while the guard lives"]
pub struct LocalDriver(PhantomData<*const ()>);

/// The thread is about to block, and does not drive its timers while it has one of these.
#[derive(Debug)]
#[must_use = "the thread drives its timers again once the guard is gone"]
pub struct Suspended {
    drivers: usize,
    _thread: PhantomData<*const ()>,
}

/// Says that this thread will call [`process`] and heed [`next_wake`] until the guard is dropped. When the last guard goes, whoever waits for
/// a timer of this thread is woken, and registers it where it is polled then.
pub fn enter() -> LocalDriver {
    let _ = LOCAL.try_with(|local| local.borrow_mut().drivers += 1);
    LocalDriver(PhantomData)
}

/// Says that this thread is about to block. Whoever waits for one of its timers is woken, as when it stops driving them; timers that are set
/// here meanwhile are global.
pub fn suspend() -> Suspended {
    let drivers = change(|local| {
        let drivers = std::mem::take(&mut local.drivers);
        local.suspended += drivers;
        drivers
    });
    Suspended { drivers, _thread: PhantomData }
}

/// Changes the number of drivers, and lets go of the wheel if there is none left.
fn change<R: Default>(change: impl FnOnce(&mut Local) -> R) -> R {
    // Without the thread-local, in the destructor of another one, there is no wheel either.
    let changed = LOCAL.try_with(|local| {
        let mut local = local.borrow_mut();
        let result = change(&mut local);
        (result, if local.drivers == 0 { local.wheel.take() } else { None })
    });
    let (result, undriven) = changed.unwrap_or_default();
    // After the borrow.
    drop(undriven);
    result
}

/// When this thread has to call [`process`] next. `None`: it has no timer.
pub fn next_wake() -> Option<Instant> {
    LOCAL.try_with(|local| local.borrow().wheel.as_ref().and_then(|local| local.wheel.next_wake())).ok().flatten()
}

/// Fires the timers of this thread that are due. `true` if it woke somebody. Without any timer it does not even read the clock.
pub fn process() -> bool {
    let wheel = LOCAL.try_with(|local| {
        let local = local.borrow();
        local.wheel.as_ref().filter(|local| local.wheel.next_wake().is_some()).map(|local| local.wheel.clone())
    });
    let Ok(Some(wheel)) = wheel else { return false };
    // An error says that wakers panicked, of which the panic hook has told: they were woken, and so were all others.
    wheel.fire_due(Instant::now()).unwrap_or(true)
}

impl LocalDriver {
    /// The wheel of this thread, if it has one.
    fn wheel(&self) -> Option<Arc<TimerWheel>> {
        LOCAL.try_with(|local| local.borrow().wheel.as_ref().map(|local| local.wheel.clone())).ok().flatten()
    }

    /// The wheel of this thread, made if need be. While the thread is suspended nobody would drive one: then it is one that was stopped.
    fn wheel_or_stopped(&self) -> Arc<TimerWheel> {
        let wheel = LOCAL.try_with(|local| {
            let mut local = local.borrow_mut();
            (local.drivers > 0).then(|| local.wheel.get_or_insert_with(LocalWheel::new).wheel.clone())
        });
        wheel.ok().flatten().unwrap_or_else(|| {
            let wheel = TimerWheel::new(Instant::now());
            // Nobody waits for a new one.
            let _ = wheel.stop();
            Arc::new(wheel)
        })
    }
}

/// Makes timers of this thread, to be polled and reset here. One that may change threads is given to [`GlobalTimer::settle`](crate::GlobalTimer::settle)
/// before that, which also has it fired if this thread is late. While the thread is [`suspend`]ed they find
/// [`TimerError::Stopped`](crate::shared::contracts::TimerError::Stopped).
impl Timers for LocalDriver {
    type Timer = Timer<TimerHandle>;

    fn timer(&self, end: Deadline) -> Self::Timer {
        self.wheel_or_stopped().timer(end)
    }
}

/// What [`process`] and [`next_wake`] do, for whoever drives any timers. The waker is woken as well when the thread stops driving, or is suspended.
impl TimerDrive for LocalDriver {
    fn poll_timers(&self, now: Instant, waker: &Waker) -> Result<Option<Instant>, TimerPanics> {
        let waker = Waker::from(Arc::new(TellWatchers { driver: Some(waker.clone()) }));
        self.wheel_or_stopped().poll_timers(now, &waker)
    }

    fn fire_due(&self, now: Instant) -> Result<bool, TimerPanics> {
        self.wheel().map_or(Ok(false), |wheel| wheel.fire_due(now))
    }

    fn next_wake(&self) -> Option<Instant> {
        next_wake()
    }
}

impl TimerLocal for LocalDriver {}

/// [`GlobalTimer::settle`](crate::GlobalTimer::settle).
pub(crate) fn settle(timer: Pin<&mut Timer<TimerHandle>>, global: &TimerHandle, watch: &Arc<Watch>) {
    let unless_there = |right: &TimerHandle| (timer.handle() != right).then(|| right.clone());
    let chosen = LOCAL.try_with(|local| {
        let mut local = local.borrow_mut();
        if local.drivers == 0 {
            return unless_there(global);
        }
        let wheel = local.wheel.get_or_insert_with(LocalWheel::new);
        let right = unless_there(&wheel.handle);
        if right.is_some() {
            wheel.have_watched(watch);
        }
        right
    });
    if let Some(right) = chosen.unwrap_or_else(|_| unless_there(global)) {
        timer.move_to(right);
    }
}

/// The waker that the wheel of a thread has for its driver: there is a new first timer. Only the thread itself sets one, so it is woken there. It
/// is woken as well when the wheel is stopped; the thread has let go of it by then, and there is nothing to tell.
struct TellWatchers {
    /// Of who drives by [`TimerDrive::poll_timers`]. [`process`] needs none.
    driver: Option<Waker>,
}

impl Wake for TellWatchers {
    fn wake(self: Arc<Self>) {
        // Without the thread-local, in the destructor of another one, no timer is put into the wheel.
        let _ = LOCAL.try_with(|local| {
            let local = local.borrow();
            let Some(local) = &local.wheel else { return };
            let Some(next) = local.wheel.next_wake() else { return };
            local.watchers.iter().filter_map(Weak::upgrade).for_each(|watcher| watcher.look_by(next));
        });
        // After the borrow, and last: it is foreign code.
        if let Some(driver) = &self.driver {
            driver.wake_by_ref();
        }
    }
}

impl Drop for LocalDriver {
    fn drop(&mut self) {
        // One that goes while the thread is suspended is among those that are held back: it is not given back later.
        change(|local| match local.drivers.checked_sub(1) {
            Some(left) => local.drivers = left,
            None => local.suspended = local.suspended.saturating_sub(1),
        });
    }
}

impl Drop for Suspended {
    fn drop(&mut self) {
        // Only those that still live.
        change(|local| {
            let back = self.drivers.min(local.suspended);
            local.suspended -= back;
            local.drivers += back;
        });
    }
}
