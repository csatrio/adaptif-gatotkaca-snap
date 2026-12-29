//! A doubly linked list of entries that carry their own links. First in, first out.

use std::ptr::NonNull;

use crate::entry::Entry;

/// The links of an entry. They mean something only while it is in a list.
#[derive(Debug, Default)]
pub(crate) struct Links {
    prev: Option<NonNull<Entry>>,
    next: Option<NonNull<Entry>>,
}

/// The entries of one slot, or those about to fire.
///
/// What is in a list is a valid pointer: whoever puts an entry in promises that it stays where it is until it was taken out. The list, and
/// the links of all that is in it, are only used under the lock of the wheel.
#[derive(Debug, Default)]
pub(crate) struct EntryList {
    head: Option<NonNull<Entry>>,
    tail: Option<NonNull<Entry>>,
}

/// The links of `entry`, by value.
///
/// # Safety
///
/// `entry` is valid, and the lock of its wheel is held.
unsafe fn links(entry: NonNull<Entry>) -> (Option<NonNull<Entry>>, Option<NonNull<Entry>>) {
    // SAFETY: valid, says the caller. The lock keeps every other access away, and no reference into the cell outlives this line.
    unsafe {
        let links = entry.as_ref().links.get();
        ((*links).prev, (*links).next)
    }
}

/// # Safety
///
/// As for [`links`].
unsafe fn set_prev(entry: NonNull<Entry>, prev: Option<NonNull<Entry>>) {
    // SAFETY: as in `links`.
    unsafe { (*entry.as_ref().links.get()).prev = prev }
}

/// # Safety
///
/// As for [`links`].
unsafe fn set_next(entry: NonNull<Entry>, next: Option<NonNull<Entry>>) {
    // SAFETY: as in `links`.
    unsafe { (*entry.as_ref().links.get()).next = next }
}

impl EntryList {
    pub(crate) fn is_empty(&self) -> bool {
        self.head.is_none()
    }

    /// Puts an entry in, behind all others.
    ///
    /// # Safety
    ///
    /// `entry` is in no list, valid, and stays so, at its address, until it was taken out. The lock of the wheel is held.
    pub(crate) unsafe fn push_front(&mut self, entry: NonNull<Entry>) {
        debug_assert_ne!(self.head, Some(entry));
        // SAFETY: `entry` is valid, says the caller, and so is what is in the list.
        unsafe {
            set_prev(entry, None);
            set_next(entry, self.head);
            match self.head {
                Some(head) => set_prev(head, Some(entry)),
                None => self.tail = Some(entry),
            }
        }
        self.head = Some(entry);
    }

    /// Takes the entry out that has been in longest. The lock of the wheel is held.
    pub(crate) fn pop_back(&mut self) -> Option<NonNull<Entry>> {
        let last = self.tail?;
        // SAFETY: it is in this list.
        unsafe { self.remove(last) };
        Some(last)
    }

    /// Takes an entry out.
    ///
    /// # Safety
    ///
    /// `entry` is in this very list. The lock of the wheel is held.
    pub(crate) unsafe fn remove(&mut self, entry: NonNull<Entry>) {
        // SAFETY: it is in the list, and its neighbours are.
        unsafe {
            let (prev, next) = links(entry);
            match prev {
                Some(prev) => set_next(prev, next),
                None => {
                    debug_assert_eq!(self.head, Some(entry));
                    self.head = next;
                }
            }
            match next {
                Some(next) => set_prev(next, prev),
                None => {
                    debug_assert_eq!(self.tail, Some(entry));
                    self.tail = prev;
                }
            }
        }
    }

    /// Shows every entry to `look`, which leaves the list alone. The lock of the wheel is held.
    pub(crate) fn for_each(&self, look: &mut impl FnMut(NonNull<Entry>)) {
        let mut at = self.head;
        while let Some(entry) = at {
            // SAFETY: it is in the list.
            at = unsafe { links(entry) }.1;
            look(entry);
        }
    }
}
