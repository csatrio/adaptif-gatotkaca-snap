//! The timers of one thread: a wheel of its own, driven by its polls.
//!
//! A thread that polls says so with [`enter`]. From then on it calls [`process`] whenever it has polled something, and waits no longer than
//! until [`next_wake`]. Only the thread itself puts timers into its wheel, so it need not be told of an earlier one.
//!
//! A thread that does not come back in time, as it computes or blocks inside of a poll, is helped out by the threads of the
//! [`GlobalTimer`](crate::GlobalTimer)s that its timers belong to: they fire what is late.

use std::cell::RefCell;
use std::marker::PhantomData;
use std::ptr;
use std::sync::{Arc, Weak};
use std::time::Instant;

use crate::driver::{Shared, wake_safely};

struct Local {
    /// How many [`LocalDriver`]s there are. Without one nobody would drive the wheel.
    drivers: usize,
    /// How many more there are that a [`Suspended`] holds back. With `drivers` it is the number of guards that live, in whatever order they go.
    suspended: usize,
    /// Made with the first timer.
    wheel: Option<Arc<Shared>>,
    /// The global wheels whose threads look after this one.
    watchers: Vec<Weak<Shared>>,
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
    LOCAL.try_with(|local| local.borrow().wheel.as_ref().and_then(|wheel| wheel.next_wake())).ok().flatten()
}

/// Fires the timers of this thread that are due. `true` if it woke somebody. Without any timer it does not even read the clock.
pub fn process() -> bool {
    let wheel = LOCAL.try_with(|local| local.borrow().wheel.as_ref().filter(|wheel| wheel.has_timers()).cloned());
    let Ok(Some(wheel)) = wheel else { return false };
    let mut woke = false;
    wheel.process(Instant::now(), |waker| {
        woke = true;
        wake_safely(waker);
    });
    woke
}

/// The wheel that is right for a local timer polled here, if it is not `at` already. On a thread that drives none that is `global`.
pub(crate) fn other_wheel(at: &Arc<Shared>, global: &Arc<Shared>) -> Option<Arc<Shared>> {
    let choose = |right: &Arc<Shared>| (!Arc::ptr_eq(at, right)).then(|| right.clone());
    let chosen = LOCAL.try_with(|local| {
        let Local { drivers, wheel, watchers, .. } = &mut *local.borrow_mut();
        if *drivers == 0 {
            return choose(global);
        }
        let right = choose(wheel.get_or_insert_with(|| Arc::new(Shared::new(Instant::now(), None, tell_watchers))));
        if let Some(wheel) = &right {
            have_watched(wheel, watchers, global);
        }
        right
    });
    chosen.unwrap_or_else(|_| choose(global))
}

/// Has the thread of `global` look after `wheel`, that of this thread, if it does not yet.
fn have_watched(wheel: &Arc<Shared>, watchers: &mut Vec<Weak<Shared>>, global: &Arc<Shared>) {
    // First, and by the address alone: each new timer comes here, and all threads count the owners of `global` right beside what is in it.
    if watchers.iter().any(|watcher| ptr::eq(watcher.as_ptr(), Arc::as_ptr(global))) {
        return;
    }
    let Some(watch) = &global.watch else { return };
    watchers.retain(|watcher| watcher.strong_count() > 0);
    watchers.push(Arc::downgrade(global));
    watch.add(wheel);
    // It has not heard of the timers that are there, of another runtime.
    if let Some(next) = wheel.next_wake() {
        global.look_by(next);
    }
}

/// The wheel of this thread has a new first timer.
fn tell_watchers() {
    // Without the thread-local, in the destructor of another one, no timer is put into the wheel.
    let _ = LOCAL.try_with(|local| {
        let local = local.borrow();
        let Some(next) = local.wheel.as_ref().and_then(|wheel| wheel.next_wake()) else { return };
        local.watchers.iter().filter_map(Weak::upgrade).for_each(|watcher| watcher.look_by(next));
    });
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
