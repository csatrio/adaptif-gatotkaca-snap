//! The timers of one thread: a wheel of its own, driven by its polls.
//!
//! A thread that polls says so with [`enter`]. From then on it calls [`process`] whenever it has polled something, and waits no longer than
//! until [`next_wake`]. Only the thread itself puts timers into its wheel, so nobody has to be told of an earlier one.

use std::cell::RefCell;
use std::marker::PhantomData;
use std::sync::Arc;
use std::time::Instant;

use crate::driver::{Shared, wake_safely};

struct Local {
    /// How many [`LocalDriver`]s there are. Without one nobody would drive the wheel.
    drivers: usize,
    /// Made with the first timer.
    wheel: Option<Arc<Shared>>,
}

thread_local! {
    static LOCAL: RefCell<Local> = const { RefCell::new(Local { drivers: 0, wheel: None }) };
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
    let drivers = change(|local| std::mem::take(&mut local.drivers));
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
        let mut local = local.borrow_mut();
        if local.drivers == 0 {
            return choose(global);
        }
        choose(local.wheel.get_or_insert_with(|| Arc::new(Shared::new(Instant::now(), || {}))))
    });
    chosen.unwrap_or_else(|_| choose(global))
}

impl Drop for LocalDriver {
    fn drop(&mut self) {
        change(|local| local.drivers -= 1);
    }
}

impl Drop for Suspended {
    fn drop(&mut self) {
        change(|local| local.drivers += self.drivers);
    }
}
