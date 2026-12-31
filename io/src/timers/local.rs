//! The timers of one thread: a wheel of its own, driven by its polls.
//!
//! A thread that polls says so with [`enter`]. From then on it calls [`process`] whenever it has polled something, and waits no longer than
//! until [`next_wake`]. Only the thread itself puts timers into its wheel, so it need not be told of an earlier one.
//!
//! A thread that does not come back in time, as it computes or blocks inside of a poll, is helped out by the threads of the
//! [`GlobalTimer`](super::GlobalTimer)s that its timers belong to: they fire what is late.

use std::cell::RefCell;
use std::marker::PhantomData;
use std::pin::Pin;
use std::ptr;
use std::sync::{Arc, Weak};
use std::task::{Wake, Waker};
use std::time::Instant;

use adaptif_gatotkaca_timers::contracts::TimerDrive;
use adaptif_gatotkaca_timers::{Timer, TimerHandle, TimerWheel};

use super::watch::Watch;

struct Local {
    /// How many [`LocalDriver`]s there are. Without one nobody would drive the wheel.
    drivers: usize,
    /// How many more there are that a [`Suspended`] holds back. With `drivers` it is the number of guards that live, in whatever order they go.
    suspended: usize,
    /// Made with the first timer.
    wheel: Option<LocalWheel>,
    /// Of the global timers whose threads look after this one.
    watchers: Vec<Weak<Watch>>,
}

struct LocalWheel {
    /// Behind an `Arc` for the watchers. It is stopped before this one goes, so none of them ever does that.
    wheel: Arc<TimerWheel>,
    /// The name of it, to compare with that of a timer.
    handle: TimerHandle,
}

impl LocalWheel {
    fn new() -> Self {
        let wheel = TimerWheel::new(Instant::now());
        // From here on `fire_due` alone is called, which leaves the waker in place. Nothing can go wrong: a new wheel has no waker to run.
        let _ = wheel.poll_timers(Instant::now(), &Waker::from(Arc::new(TellWatchers)));
        Self { handle: wheel.handle(), wheel: Arc::new(wheel) }
    }

    /// Wakes whoever waits for a timer of it. Not while `LOCAL` is borrowed: wakers run foreign code.
    fn stop(&self) {
        // An error says that wakers panicked, of which the panic hook has told; all others were woken.
        let _ = self.wheel.stop();
    }
}

impl Drop for Local {
    /// The thread ends. It still has a wheel if a [`LocalDriver`] was leaked.
    fn drop(&mut self) {
        if let Some(wheel) = self.wheel.take() {
            wheel.stop();
        }
    }
}

thread_local! {
    static LOCAL: RefCell<Local> = const { RefCell::new(Local { drivers: 0, suspended: 0, wheel: None, watchers: Vec::new() }) };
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
        if local.drivers > 0 {
            return (result, None);
        }
        local.watchers.clear();
        (result, local.wheel.take())
    });
    let (result, wheel) = changed.unwrap_or_default();
    // After the borrow: wakers run foreign code.
    if let Some(wheel) = wheel {
        wheel.stop();
    }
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

/// Makes `timer` one of the calling thread, or one of the wheel `global` if the thread drives none ([`enter`]). To be called before each poll and each reset
/// of a local timer: its task may be on another thread than the last time, and only the thread itself may set timers of its wheel.
///
/// Nobody steps in if the thread does not come back: for that there is [`GlobalTimer::settle`](super::GlobalTimer::settle).
pub fn settle(timer: Pin<&mut Timer<TimerHandle>>, global: &TimerHandle) {
    settle_watched(timer, global, None);
}

pub(super) fn settle_watched(timer: Pin<&mut Timer<TimerHandle>>, global: &TimerHandle, watch: Option<&Arc<Watch>>) {
    if let Some(right) = other_wheel(timer.handle(), global, watch) {
        timer.move_to(right);
    }
}

/// The wheel that is right for a local timer polled here, if it is not `at` already. On a thread that drives none that is `global`.
fn other_wheel(at: &TimerHandle, global: &TimerHandle, watch: Option<&Arc<Watch>>) -> Option<TimerHandle> {
    let choose = |right: &TimerHandle| (at != right).then(|| right.clone());
    let chosen = LOCAL.try_with(|local| {
        let Local { drivers, wheel, watchers, .. } = &mut *local.borrow_mut();
        if *drivers == 0 {
            return choose(global);
        }
        let local = wheel.get_or_insert_with(LocalWheel::new);
        let right = choose(&local.handle);
        if right.is_some()
            && let Some(watch) = watch
        {
            have_watched(&local.wheel, watchers, watch);
        }
        right
    });
    chosen.unwrap_or_else(|_| choose(global))
}

/// Has the thread of `watch` look after `wheel`, that of this thread, if it does not yet.
fn have_watched(wheel: &Arc<TimerWheel>, watchers: &mut Vec<Weak<Watch>>, watch: &Arc<Watch>) {
    // First, and by the address alone: each new timer comes here, and all threads count the owners of `watch` right beside what is in it.
    if watchers.iter().any(|watcher| ptr::eq(watcher.as_ptr(), Arc::as_ptr(watch))) {
        return;
    }
    watchers.retain(|watcher| watcher.strong_count() > 0);
    watchers.push(Arc::downgrade(watch));
    watch.add(wheel);
    // It has not heard of the timers that are there, of another runtime.
    if let Some(next) = wheel.next_wake() {
        watch.look_by(next);
    }
}

/// The waker that the wheel of a thread has for its driver: there is a new first timer. Only the thread itself sets one, so it is woken there. It
/// is woken as well when the wheel is stopped; the thread has let go of it by then, and there is nothing to tell.
struct TellWatchers;

impl Wake for TellWatchers {
    fn wake(self: Arc<Self>) {
        self.wake_by_ref();
    }

    fn wake_by_ref(self: &Arc<Self>) {
        // Without the thread-local, in the destructor of another one, no timer is put into the wheel.
        let _ = LOCAL.try_with(|local| {
            let local = local.borrow();
            let Some(next) = local.wheel.as_ref().and_then(|local| local.wheel.next_wake()) else { return };
            local.watchers.iter().filter_map(Weak::upgrade).for_each(|watcher| watcher.look_by(next));
        });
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
