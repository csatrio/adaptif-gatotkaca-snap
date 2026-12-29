//! One level of the wheel: 64 slots.

use std::ptr::NonNull;

use crate::entry::Entry;
use crate::list::EntryList;
use crate::wheel::NUM_LEVELS;

/// Slots of a level. The arithmetic needs a power of two, and the bit field 64.
const SLOTS: usize = 64;

#[derive(Debug)]
pub(crate) struct Level {
    level: usize,
    /// A bit for each slot that has entries, the lowest for slot 0: finding the next one takes no search.
    occupied: u64,
    /// The entries whose `cached_when` falls into each slot.
    slots: [EntryList; SLOTS],
}

/// The slot that is due next, and when.
#[derive(Debug)]
pub(crate) struct Expiration {
    pub(crate) level: usize,
    pub(crate) slot: usize,
    pub(crate) deadline: u64,
}

impl Level {
    pub(crate) fn new(level: usize) -> Self {
        Self { level, occupied: 0, slots: std::array::from_fn(|_| EntryList::default()) }
    }

    /// The ticks that a slot covers.
    fn slot_range(&self) -> u64 {
        1 << (6 * self.level)
    }

    fn slot_for(&self, tick: u64) -> usize {
        ((tick >> (6 * self.level)) % SLOTS as u64) as usize
    }

    /// The next slot that has entries, seen from `now`.
    pub(crate) fn next_expiration(&self, now: u64) -> Option<Expiration> {
        if self.occupied == 0 {
            return None;
        }
        // Counted from the slot after the one of `now`. The slots of the top level are a ring: what is farther away than the wheel reaches
        // goes in there too, and comes round as often as it takes. So what is in the slot of `now` itself is a whole round away, behind all
        // others. The original takes it for the first (`PARITY.md`, W9). On the other levels nothing is there, or in a slot before it.
        let now_slot = self.slot_for(now);
        let ahead = self.occupied.rotate_right(now_slot as u32 + 1).trailing_zeros() as usize + 1;
        debug_assert!(now_slot + ahead < SLOTS || self.level == NUM_LEVELS - 1);
        let slot = (now_slot + ahead) % SLOTS;
        let deadline = (now & !(self.slot_range() - 1)) + ahead as u64 * self.slot_range();
        Some(Expiration { level: self.level, slot, deadline })
    }

    /// # Safety
    ///
    /// As for [`EntryList::push_front`].
    pub(crate) unsafe fn add(&mut self, entry: NonNull<Entry>) {
        // SAFETY: valid, says the caller.
        let slot = self.slot_for(unsafe { entry.as_ref() }.cached_when());
        // SAFETY: the caller's promise.
        unsafe { self.slots[slot].push_front(entry) };
        self.occupied |= 1 << slot;
    }

    /// # Safety
    ///
    /// `entry` is in this level, and its `cached_when` what it was when it was added. The lock of the wheel is held.
    pub(crate) unsafe fn remove(&mut self, entry: NonNull<Entry>) {
        // SAFETY: valid, since it is in a list.
        let slot = self.slot_for(unsafe { entry.as_ref() }.cached_when());
        // SAFETY: `add` put it into this slot.
        unsafe { self.slots[slot].remove(entry) };
        if self.slots[slot].is_empty() {
            self.occupied &= !(1 << slot);
        }
    }

    pub(crate) fn take_slot(&mut self, slot: usize) -> EntryList {
        self.occupied &= !(1 << slot);
        std::mem::take(&mut self.slots[slot])
    }

    pub(crate) fn for_each(&self, look: &mut impl FnMut(NonNull<Entry>)) {
        for slot in &self.slots {
            slot.for_each(look);
        }
    }
}
