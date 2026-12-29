//! What the wheel and the owner of a timer share.
//!
//! # Who may touch what
//!
//! An [`Entry`] lies inside its owner, a [`Timer`](crate::Timer). While it is registered the wheel points to it, so it stays pinned, and is
//! taken out before it goes away.
//!
//! - Everything in it is written under the lock of the wheel, by the owner and by the wheel. The one exception is an entry that has not been
//!   pinned yet, which no other thread knows.
//! - Without the lock only `state` is read, an atomic.
//! - No waker is woken or dropped under the lock, as either may run any code, timers included. A waker is cloned under it.
//!
//! # State
//!
//! `state` is the tick at which the timer expires, or one of the flags below. `cached_when` is the tick by which the wheel has filed the
//! entry. The two differ on purpose:
//!
//! - To move a timer to a later tick changes `state` alone. When the wheel comes to the slot, it finds the new tick and files the entry
//!   anew. Only a tick before `cached_when` has to change the lists.
//! - To disarm one sets `state` to `NEVER`. If it is set again in time, the lists never hear of it. Otherwise the wheel finds `NEVER` in
//!   the slot and lets go of the entry, without waking anybody.
//!
//! So a timeout that is set and disarmed around each request goes through the lists about once for each of its periods.

use std::cell::UnsafeCell;
use std::marker::PhantomPinned;
use std::sync::atomic::{AtomicU64, Ordering::Relaxed};
use std::task::{Poll, Waker};

use crate::list::Links;

/// Not in the wheel: it has fired.
const FIRED: u64 = u64::MAX;
/// Not in the wheel: nothing is set.
const IDLE: u64 = u64::MAX - 1;
/// In no wheel, but set: the next poll registers it. So it begins, and so it is when it leaves one wheel for another.
const NEW: u64 = u64::MAX - 2;
/// In the list of what fires in this pass.
const PENDING_FIRE: u64 = u64::MAX - 3;
/// In that list, but disarmed.
const PENDING_SILENT: u64 = u64::MAX - 4;
/// In a slot, but disarmed.
const NEVER: u64 = u64::MAX - 5;
/// The latest tick for which a timer can be set.
pub(crate) const MAX_TICK: u64 = NEVER - 1;

/// `cached_when` of what is in the list of what fires, not in a slot.
pub(crate) const PENDING: u64 = u64::MAX;

#[derive(Debug)]
pub(crate) struct Entry {
    state: AtomicU64,
    cached_when: AtomicU64,
    pub(crate) links: UnsafeCell<Links>,
    /// Of the task that was last told `Pending`.
    waker: UnsafeCell<Option<Waker>>,
    /// The wheel points here. It also keeps `&mut Timer` from claiming that nobody else does.
    _pinned: PhantomPinned,
}

// SAFETY: the pointers in `links` and the cells are only used under the lock of the wheel; see "Who may touch what".
unsafe impl Send for Entry {}
// SAFETY: as above. Through a shared reference without the lock, only `state` is read.
unsafe impl Sync for Entry {}

impl Entry {
    /// An entry with nothing set.
    pub(crate) fn idle() -> Self {
        Self {
            state: AtomicU64::new(IDLE),
            cached_when: AtomicU64::new(0),
            links: UnsafeCell::default(),
            waker: UnsafeCell::new(None),
            _pinned: PhantomPinned,
        }
    }

    /// An entry that its first poll registers.
    pub(crate) fn new() -> Self {
        Self { state: AtomicU64::new(NEW), ..Self::idle() }
    }

    fn state(&self) -> u64 {
        self.state.load(Relaxed)
    }

    pub(crate) fn cached_when(&self) -> u64 {
        self.cached_when.load(Relaxed)
    }

    pub(crate) fn is_fired(&self) -> bool {
        self.state() == FIRED
    }

    /// Whether it will fire, or has.
    pub(crate) fn is_armed(&self) -> bool {
        !matches!(self.state(), IDLE | NEVER | PENDING_SILENT)
    }

    /// Whether the wheel points to it.
    pub(crate) fn is_registered(&self) -> bool {
        self.state() <= PENDING_FIRE
    }

    /// Whether a poll has to register it.
    pub(crate) fn is_new(&self) -> bool {
        self.state() == NEW
    }

    /// It has been taken out of its wheel, for another one. What was due counts as fired. Its waker stays. Under the lock.
    pub(crate) fn leave(&self) {
        let state = match self.state() {
            PENDING_FIRE => FIRED,
            NEVER | PENDING_SILENT => IDLE,
            tick if tick <= MAX_TICK => NEW,
            unregistered => unregistered,
        };
        self.state.store(state, Relaxed);
    }

    /// Sets the expiration of an entry that is in no list. Under the lock.
    pub(crate) fn set_expiration(&self, tick: u64) {
        debug_assert!(tick <= MAX_TICK);
        self.state.store(tick, Relaxed);
        self.cached_when.store(tick, Relaxed);
    }

    /// Moves the expiration if the entry can stay in its slot. `false`: nothing changed, it has to be registered anew. Under the lock.
    pub(crate) fn move_expiration(&self, tick: u64) -> bool {
        debug_assert!(tick <= MAX_TICK);
        let in_slot = self.state() <= NEVER;
        if in_slot && tick >= self.cached_when() {
            self.state.store(tick, Relaxed);
            return true;
        }
        false
    }

    /// Under the lock.
    pub(crate) fn disarm(&self) {
        let state = match self.state() {
            FIRED | NEW => IDLE,
            PENDING_FIRE => PENDING_SILENT,
            tick if tick <= MAX_TICK => NEVER,
            disarmed => disarmed,
        };
        self.state.store(state, Relaxed);
    }

    /// `Ready` if it has fired. Otherwise keeps the waker, unless it is disarmed. The second is the waker that was replaced, for the caller
    /// to drop once the lock is released.
    ///
    /// # Safety
    ///
    /// The lock is held.
    pub(crate) unsafe fn poll(&self, waker: &Waker) -> (Poll<()>, Option<Waker>) {
        if self.is_fired() {
            return (Poll::Ready(()), None);
        }
        if !self.is_armed() {
            return (Poll::Pending, None);
        }
        // SAFETY: under the lock nobody else uses the cell. The reference ends here, before `clone` runs foreign code.
        if unsafe { (*self.waker.get()).as_ref() }.is_some_and(|old| old.will_wake(waker)) {
            return (Poll::Pending, None);
        }
        let new = waker.clone();
        // SAFETY: as above.
        (Poll::Pending, unsafe { (*self.waker.get()).replace(new) })
    }

    /// Takes the waker out, and leaves everything else.
    ///
    /// # Safety
    ///
    /// The lock is held.
    pub(crate) unsafe fn take_waker(&self) -> Option<Waker> {
        // SAFETY: under the lock nobody else uses the cell.
        unsafe { (*self.waker.get()).take() }
    }

    /// The slot it is in is due at `now`. `Ok`: the caller puts it into the list of what fires. `Err`: it was moved to that tick, by which
    /// the caller files it. Under the lock, and in no list.
    pub(crate) fn mark_pending(&self, now: u64) -> Result<(), u64> {
        let (state, result) = match self.state() {
            NEVER => (PENDING_SILENT, Ok(())),
            tick if tick > now => {
                debug_assert!(tick <= MAX_TICK);
                (tick, Err(tick))
            }
            _ => (PENDING_FIRE, Ok(())),
        };
        self.state.store(state, Relaxed);
        self.cached_when.store(result.err().unwrap_or(PENDING), Relaxed);
        result
    }

    /// Fires an entry that has left the lists, or lets go of it if it is disarmed. Gives its waker, and whether to wake that or only to drop
    /// it: both once the lock is released.
    ///
    /// # Safety
    ///
    /// The lock is held.
    pub(crate) unsafe fn fire(&self) -> (Option<Waker>, bool) {
        let silent = !self.is_armed();
        // SAFETY: the caller's promise.
        let waker = unsafe { self.take_waker() };
        self.state.store(if silent { IDLE } else { FIRED }, Relaxed);
        (waker, !silent)
    }
}
