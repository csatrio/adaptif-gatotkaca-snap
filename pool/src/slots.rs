//! The slots of a blocking pool's workers, without locks: a fixed table of `max_threads` [`Slot`]s, under the bitmaps of
//! [`crate::bitmap`] (which slots are in use, which workers sleep and can be claimed). How the pool uses them, and the invariants,
//! are in the module docs of [`crate::blocking`].

use std::sync::atomic::Ordering::{Acquire, Release};

use crate::sync::{AtomicBool, AtomicU32, Backoff, Unparker, UnsafeCell, is_finished, thread};

/// The handle cell holds no `JoinHandle`, and nobody touches it.
const HANDLE_EMPTY: u32 = 0;
/// A spawner (storing) or a shutdown (joining) owns the handle cell.
const HANDLE_BUSY: u32 = 1;
/// The handle cell holds a `JoinHandle` (the slot's last occupant's, at least).
const HANDLE_READY: u32 = 2;

/// A worker's slot. A worker occupies one from its start until it has left the pool's counts;
/// then the slot is free for the next one.
pub struct Slot {
    /// Set by whoever claimed this worker's sleeping bit, after it copied `unparker`.
    pub notified: AtomicBool,
    /// The occupant's unparker. Written by the occupant when it starts, before its sleeping bit
    /// is ever set; read by a claimer only after it cleared that bit, and before it sets
    /// `notified` (the occupant leaves only after a notification, or after clearing its own bit).
    unparker: UnsafeCell<Option<Unparker>>,
    /// `HANDLE_*`: who owns `handle`.
    handle_state: AtomicU32,
    /// For `shutdown` to join: the `JoinHandle` of the slot's last occupant, and those of earlier
    /// occupants whose threads had not finished when the next one was started.
    handle: UnsafeCell<Vec<thread::JoinHandle<()>>>,
}

// SAFETY: `unparker` is written by the occupant only before its sleeping bit is first set, and read
// (cloned) by a claimer only after the `SeqCst` read-modify-write that cleared that bit, which
// orders the write before it; the occupant cannot leave (and a next occupant cannot write) until
// the claimer sets `notified` after its read. `handle` is touched only by the thread that moved
// `handle_state` to `HANDLE_BUSY` (see `begin_store` and `join`). `Unparker` and `JoinHandle<()>`
// are `Send + Sync`.
unsafe impl Sync for Slot {}

impl Slot {
    /// A slot nobody occupies.
    pub fn new() -> Self {
        Self {
            notified: AtomicBool::new(false),
            unparker: UnsafeCell::new(None),
            handle_state: AtomicU32::new(HANDLE_EMPTY),
            handle: UnsafeCell::new(Vec::new()),
        }
    }

    /// The occupant records its unparker, when it starts.
    ///
    /// # Safety
    /// Called by the slot's occupant, before it first sets its sleeping bit.
    pub unsafe fn set_unparker(&self, unparker: Unparker) {
        // SAFETY: the caller's contract: no claimer reads it before the bit is set (see `Sync`).
        self.unparker.with_mut(|u| unsafe { *u = Some(unparker) });
    }

    /// A copy of the occupant's unparker. A worker records it before it sleeps, so it is there.
    ///
    /// # Safety
    /// Called by the thread that cleared the occupant's sleeping bit, before it sets `notified`.
    pub unsafe fn unparker(&self) -> Option<Unparker> {
        // SAFETY: the caller's contract (see `Sync`).
        self.unparker.with(|u| unsafe { (*u).clone() })
    }

    /// The spawner of a new occupant takes the handle cell (dropping the `JoinHandle`s of the
    /// earlier occupants whose threads have finished). `false` if a shutdown is joining it.
    pub fn begin_store(&self) -> bool {
        let mut s = self.handle_state.load(Acquire);
        loop {
            if s == HANDLE_BUSY {
                return false;
            }
            match self.handle_state.compare_exchange(s, HANDLE_BUSY, Acquire, Acquire) {
                Ok(_) => break,
                Err(actual) => s = actual,
            }
        }
        if s == HANDLE_READY {
            // SAFETY: `HANDLE_BUSY` is ours: nobody else touches the cell.
            self.handle.with_mut(|h| unsafe { (*h).retain(|handle| !is_finished(handle)) });
        }
        true
    }

    /// The spawner gives the cell back, with the new occupant's `JoinHandle` if it started.
    ///
    /// # Safety
    /// After a `begin_store` that returned `true`, by the same thread.
    pub unsafe fn end_store(&self, handle: Option<thread::JoinHandle<()>>) {
        // SAFETY: `HANDLE_BUSY` is ours (the caller's contract).
        let ready = self.handle.with_mut(|h| unsafe {
            (*h).extend(handle);
            !(*h).is_empty()
        });
        // Release: the handle before the state that hands it over.
        self.handle_state.store(if ready { HANDLE_READY } else { HANDLE_EMPTY }, Release);
    }

    /// Join the threads whose handles are here (shutdown). Waits for a spawner that is storing
    /// one, and for another shutdown that is joining them.
    pub fn join(&self) {
        let backoff = Backoff::new();
        loop {
            match self.handle_state.load(Acquire) {
                HANDLE_EMPTY => return,
                HANDLE_READY => {
                    if self.handle_state.compare_exchange(HANDLE_READY, HANDLE_BUSY, Acquire, Acquire).is_err() {
                        continue;
                    }
                    // SAFETY: `HANDLE_BUSY` is ours.
                    for handle in self.handle.with_mut(|h| unsafe { std::mem::take(&mut *h) }) {
                        let _ = handle.join();
                    }
                    // After the join: another shutdown waiting here returns once the thread is gone.
                    self.handle_state.store(HANDLE_EMPTY, Release);
                    return;
                }
                _ => backoff.snooze(),
            }
        }
    }
}

impl Default for Slot {
    fn default() -> Self {
        Self::new()
    }
}
