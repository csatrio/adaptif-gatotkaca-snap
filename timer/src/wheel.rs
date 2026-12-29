//! The wheel itself: six levels of 64 slots, and the entries about to fire. It knows ticks, not clocks.
//!
//! | Level | A slot covers | The level covers |
//! |---|---|---|
//! | 0 | 1 ms | 64 ms |
//! | 1 | 64 ms | 4 s |
//! | 2 | 4 s | 4 min |
//! | 3 | 4 min | 4 h |
//! | 4 | 4 h | 12 days |
//! | 5 | 12 days | 2 years |
//!
//! When a slot of level 0 is due, its entries fire. When one of a higher level is, its entries move down.

use std::ptr::NonNull;

use crate::entry::{Entry, PENDING};
use crate::level::{Expiration, Level};
use crate::list::EntryList;

pub(crate) const NUM_LEVELS: usize = 6;

/// The ticks that the wheel covers, about two years. What is farther away goes round on the top level.
const MAX_DURATION: u64 = (1 << (6 * NUM_LEVELS)) - 1;

#[derive(Debug)]
pub(crate) struct Wheel {
    /// The tick up to which everything was processed.
    elapsed: u64,
    levels: Box<[Level; NUM_LEVELS]>,
    /// What fires in this pass.
    pending: EntryList,
}

// SAFETY: the wheel points to entries that live on other threads. It is only used under its lock, and every access through those pointers
// keeps to the rules in `entry.rs`, "Who may touch what".
unsafe impl Send for Wheel {}

impl Wheel {
    pub(crate) fn new() -> Self {
        Self { elapsed: 0, levels: Box::new(std::array::from_fn(Level::new)), pending: EntryList::default() }
    }

    pub(crate) fn elapsed(&self) -> u64 {
        self.elapsed
    }

    /// Puts an entry in at its expiration. `false`: that has passed, and the entry is in no list.
    ///
    /// # Safety
    ///
    /// `entry` is in no list, has a tick as its state, and stays valid, at its address, until it left the wheel. The lock is held.
    pub(crate) unsafe fn insert(&mut self, entry: NonNull<Entry>) -> bool {
        // SAFETY: valid, says the caller.
        let when = unsafe { entry.as_ref() }.cached_when();
        if when <= self.elapsed {
            return false;
        }
        let level = level_for(self.elapsed, when);
        // SAFETY: the caller's promise.
        unsafe { self.levels[level].add(entry) };
        true
    }

    /// Takes an entry out.
    ///
    /// # Safety
    ///
    /// `entry` is in this wheel. The lock is held.
    pub(crate) unsafe fn remove(&mut self, entry: NonNull<Entry>) {
        // SAFETY: valid, since it is in the wheel.
        let when = unsafe { entry.as_ref() }.cached_when();
        if when == PENDING {
            // SAFETY: `PENDING` says that it is in this list.
            unsafe { self.pending.remove(entry) };
        } else {
            debug_assert!(self.elapsed <= when, "elapsed={}; when={when}", self.elapsed);
            // SAFETY: the level is the one it was added to: `elapsed` cannot pass the start of a slot that has entries without emptying it.
            unsafe { self.levels[level_for(self.elapsed, when)].remove(entry) };
        }
    }

    /// The tick at which something has to be done: no later than the first expiration.
    pub(crate) fn poll_at(&self) -> Option<u64> {
        self.next_expiration().map(|expiration| expiration.deadline)
    }

    /// The next entry that is due by `now`, taken out of the wheel. `None`: there is none, and the wheel stands at `now`.
    pub(crate) fn poll(&mut self, now: u64) -> Option<NonNull<Entry>> {
        loop {
            if let Some(entry) = self.pending.pop_back() {
                return Some(entry);
            }
            match self.next_expiration() {
                Some(expiration) if expiration.deadline <= now => {
                    self.empty_slot(&expiration);
                    self.set_elapsed(expiration.deadline);
                }
                _ => {
                    self.set_elapsed(now);
                    return None;
                }
            }
        }
    }

    pub(crate) fn for_each(&self, look: &mut impl FnMut(NonNull<Entry>)) {
        for level in self.levels.iter() {
            level.for_each(look);
        }
        self.pending.for_each(look);
    }

    fn next_expiration(&self) -> Option<Expiration> {
        if !self.pending.is_empty() {
            return Some(Expiration { level: 0, slot: 0, deadline: self.elapsed });
        }
        // Nothing on a higher level is due before what is on a lower one.
        let next = self.levels.iter().find_map(|level| level.next_expiration(self.elapsed));
        debug_assert!(next.as_ref().is_none_or(|next| {
            self.levels.iter().filter_map(|level| level.next_expiration(self.elapsed)).all(|other| other.deadline >= next.deadline)
        }));
        next
    }

    /// Queues what is due in a slot, and moves the rest to where it belongs now.
    fn empty_slot(&mut self, expiration: &Expiration) {
        // All of them at once: on the top level one may come back into the same slot, for the next round.
        let mut entries = self.levels[expiration.level].take_slot(expiration.slot);
        while let Some(entry) = entries.pop_back() {
            // SAFETY: it was in the slot, so it is valid. Now it is in no list.
            match unsafe { entry.as_ref() }.mark_pending(expiration.deadline) {
                // SAFETY: as above; it stays valid, since its owner takes it out before it goes.
                Ok(()) => unsafe { self.pending.push_front(entry) },
                // SAFETY: the same.
                Err(tick) => unsafe { self.levels[level_for(expiration.deadline, tick)].add(entry) },
            }
        }
    }

    fn set_elapsed(&mut self, when: u64) {
        debug_assert!(self.elapsed <= when, "elapsed={}; when={when}", self.elapsed);
        self.elapsed = when;
    }
}

/// The level of an entry for `when`: that of the highest group of six bits in which it differs from `elapsed`.
fn level_for(elapsed: u64, when: u64) -> usize {
    // At least the lowest group, at most the highest.
    let differs = ((elapsed ^ when) | 0b11_1111).min(MAX_DURATION);
    differs.ilog2() as usize / 6
}
