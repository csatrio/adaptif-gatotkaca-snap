//! A ring of jobs with one owner and many thieves. Lock-free: no mutex on any path.
//!
//! Adapted from the ring of `adaptif-gatotkaca-threadpool` (`src/blocking/queue.rs`), itself adapted from tokio's work-stealing run
//! queue (`tokio/src/runtime/scheduler/multi_thread/queue.rs`, MIT, Copyright (c) Tokio Contributors). What the source has:
//!
//! - The owner pushes: a slot write and a `Release` store of `tail`, no read-modify-write.
//! - A thief takes with tokio's two-step claim: a CAS moves the real head past the jobs while the steal head stays behind them,
//!   the jobs are read, then the steal head catches up. While the heads differ the owner cannot reuse the slots, and other
//!   thieves see [`Pop::Busy`].
//! - A full ring grows: the owner *freezes* it (it waits until no claim is in flight, then sets the steal head one past the real
//!   head, which thieves already read as [`Pop::Busy`]), moves the jobs to a larger slot array, frees the old one and unfreezes. A
//!   thief reads the slot array only after its claim, and no claim can be made while the ring is frozen or begin before the
//!   owner's unfreeze is visible, so nobody holds the old array when it is freed. A ring never shrinks: it keeps the size of its
//!   largest burst. A ring is strictly FIFO.
//!
//! What is added here, both as tokio has them:
//!
//! - **The owner's pop** (`Ring::pop`). It takes the oldest job with one CAS and never waits: while a thief's claim is in flight it
//!   moves the real head alone and leaves the steal head to the thief. The jobs past the real head are the owner's to take whatever
//!   a thief is doing with those before it, so it neither reports a ring empty that has jobs, nor spins on a thief that the system
//!   has taken off its processor. The price: the real head may move under a claim, so a thief releases its claim with a CAS that
//!   takes the real head as it finds it, where the source had a plain store.
//! - **A thief's batch** (`Ring::steal_half_into`). One claim covers half of the jobs, rounded up. The oldest is returned, the others
//!   are written to the thief's own ring past its `tail`, published there with one store, and then the claim is released. The
//!   thief makes room in its own ring *before* it claims, and takes no more than fits: a thief that grew its ring under a claim
//!   would wait for the thieves of its own ring while its victim waits for it, and two workers that steal from each other would
//!   wait for ever.
//!
//! The words:
//!
//! - `head` is `(steal << 32) | real`. `real` is the next job to take. `steal == real`: at rest. `steal` behind `real`: a claim on
//!   the jobs `steal..` is in flight (to where, only the claimant knows, since the owner's pops move `real` on). `steal == real + 1`:
//!   frozen by the owner.
//! - Who writes `head`: a thief's claim and the owner's freeze, both only from `steal == real`; the claimant's release and the
//!   owner's pop, while the claim is in flight; the owner's unfreeze. Every one of them has read the last unfreeze, or made it, and
//!   writes with `Release`: so whoever reads `head` with `Acquire` sees the slot array of that unfreeze, or a later one.
//! - `tail`, `slots` and `mask` are stored by the owner alone.
//!
//! [`Owner`] and [`Stealer`] are the safe interface: the one owner is a value that is not `Sync` and not `Clone`.

use std::{
    cell::Cell,
    fmt,
    marker::PhantomData,
    mem::MaybeUninit,
    ptr,
    sync::atomic::Ordering::{AcqRel, Acquire, Relaxed, Release},
};

use crate::sync::{Arc, AtomicBool, AtomicPtr, AtomicU32, AtomicU64, Backoff, CachePadded, UnsafeCell};

/// Result of taking work that other threads take too.
#[derive(Debug, PartialEq, Eq)]
pub enum Pop<B> {
    /// The work.
    Taken(B),
    /// Nothing queued.
    Empty,
    /// Another thread is in the middle of taking jobs, or the owner is growing the ring: look again soon, do not park.
    Busy,
}

impl<B> Pop<B> {
    /// The same result, with `f` applied to what was taken.
    pub fn map<C>(self, f: impl FnOnce(B) -> C) -> Pop<C> {
        match self {
            Pop::Taken(b) => Pop::Taken(f(b)),
            Pop::Empty => Pop::Empty,
            Pop::Busy => Pop::Busy,
        }
    }
}

/// Smallest capacity a ring starts with. Capacities are powers of two.
pub const MIN_RING: usize = 2;
/// Largest capacity a ring starts with. It grows beyond.
pub const MAX_RING: usize = 1 << 16;

/// Most jobs a ring holds: its `u32` indices wrap, and `tail - steal` must stay below `2^31`.
const RING_LIMIT: u32 = 1 << 30;

type Slot<J> = UnsafeCell<MaybeUninit<J>>;

/// A slot array of `capacity` slots, as the thin pointer of a `Box<[Slot<J>]>`.
fn alloc_slots<J>(capacity: u32) -> *mut Slot<J> {
    let slots: Box<[Slot<J>]> = (0..capacity).map(|_| UnsafeCell::new(MaybeUninit::uninit())).collect();
    Box::into_raw(slots).cast::<Slot<J>>()
}

/// Free a slot array from [`alloc_slots`]. The jobs left in it are not dropped (`MaybeUninit`).
///
/// # Safety
/// `slots` comes from `alloc_slots(capacity)`, is freed once, and no thread uses it afterwards.
unsafe fn free_slots<J>(slots: *mut Slot<J>, capacity: u32) {
    // SAFETY: the caller's contract: the allocation of a `Box<[Slot<J>]>` of `capacity` slots,
    // rebuilt from its own pointer (the provenance of the whole slice), and freed once.
    drop(unsafe { Box::from_raw(ptr::slice_from_raw_parts_mut(slots, capacity as usize)) });
}

/// Move the job of slot `index & mask` out.
///
/// # Safety
/// `slots` is a live array of `mask + 1` slots, the slot holds a job, and the caller is the one thread entitled to it: no other
/// thread reads or writes the slot until the caller lets go of it (by the protocol in the module docs).
#[inline]
unsafe fn read_slot<J>(slots: *mut Slot<J>, mask: u32, index: u32) -> J {
    // SAFETY: the caller's contract: in bounds of a live array (`index & mask <= mask`), initialised, and ours alone.
    unsafe { (*slots.add((index & mask) as usize)).with(|p| ptr::read(p).assume_init()) }
}

/// Put `job` in slot `index & mask`, which holds none.
///
/// # Safety
/// `slots` is a live array of `mask + 1` slots, and no other thread accesses the slot until the owner's `tail` publishes it.
#[inline]
unsafe fn write_slot<J>(slots: *mut Slot<J>, mask: u32, index: u32, job: J) {
    // SAFETY: the caller's contract: in bounds of a live array, and ours alone. The old content is not a job: nothing to drop.
    unsafe { (*slots.add((index & mask) as usize)).with_mut(|p| ptr::write(p, MaybeUninit::new(job))) }
}

/// The ring itself. Its operations are unsafe where they are the owner's; [`Owner`] and [`Stealer`] wrap one in safe values, and
/// [`crate::lanes`] keeps a table of them.
pub(crate) struct Ring<J> {
    /// `(steal << 32) | real` (module docs). The owner may only reuse slots before `steal`.
    head: CachePadded<AtomicU64>,
    /// Next slot the owner writes. Only the owner stores it.
    tail: CachePadded<AtomicU32>,
    /// The slot array (`mask + 1` slots). Replaced, with `mask`, only by the owner while the
    /// ring is frozen; a thief reads both only after its claim (see `steal`).
    slots: AtomicPtr<Slot<J>>,
    /// Capacity - 1 (a power of two, minus one).
    mask: AtomicU32,
    /// For the lane table: a producer owns this lane.
    pub(crate) in_use: AtomicBool,
}

// SAFETY: a job moves between threads only through the ring's protocol: `tail` is published with
// `Release`, and a job is claimed by a CAS on `head`. So `J: Send` is all a job needs.
unsafe impl<J: Send> Send for Ring<J> {}
// SAFETY: concurrent thieves each read only slots their CAS on `head` claimed, and the one
// owner writes only slots no thief holds, takes only jobs past every claim, and replaces the slot array only while frozen (see
// `push`, `pop` and `grow`).
unsafe impl<J: Send> Sync for Ring<J> {}

#[inline]
fn unpack(head: u64) -> (u32, u32) {
    ((head >> 32) as u32, head as u32)
}

#[inline]
fn pack(steal: u32, real: u32) -> u64 {
    ((steal as u64) << 32) | real as u64
}

impl<J> Ring<J> {
    /// An empty ring of `capacity` slots, owned by a producer (`in_use`).
    pub(crate) fn new(capacity: usize) -> Self {
        assert!(
            capacity.is_power_of_two() && (MIN_RING..=MAX_RING).contains(&capacity),
            "a ring starts with a power of two between {MIN_RING} and {MAX_RING} slots, not {capacity}"
        );
        let capacity = capacity as u32;
        Self {
            head: CachePadded::new(AtomicU64::new(0)),
            tail: CachePadded::new(AtomicU32::new(0)),
            slots: AtomicPtr::new(alloc_slots::<J>(capacity)),
            mask: AtomicU32::new(capacity - 1),
            in_use: AtomicBool::new(true),
        }
    }

    /// Push as the owner.
    ///
    /// # Safety
    /// Only one thread at a time is the owner: it alone calls `push`, `pop`, and `steal_half_into` with this ring as `dst`.
    pub(crate) unsafe fn push(&self, job: J) {
        // Acquire: a thief's release of `steal` happens before we write its slot again.
        let (steal, _) = unpack(self.head.load(Acquire));
        // Only this thread stores `tail`, `slots` and `mask`.
        let tail = self.tail.load(Relaxed);
        let mut mask = self.mask.load(Relaxed);
        if tail.wrapping_sub(steal) > mask {
            // SAFETY: we are the owner (the caller's contract).
            mask = unsafe { self.grow(tail, 0) };
        }
        let slots = self.slots.load(Relaxed);
        // SAFETY: `tail - steal < capacity`, so a thief that read this slot has released
        // `head`; only the owner writes slots, `slots` is this owner's current array, and nobody else accesses the slot until
        // `tail` publishes it.
        unsafe { write_slot(slots, mask, tail, job) };
        self.tail.store(tail.wrapping_add(1), Release);
    }

    /// The ring is full, or a batch needs room: move its jobs to a slot array of twice the size, or of `at_least` slots if that is
    /// more. Returns the new mask.
    ///
    /// # Safety
    /// Only the owner calls it, and holds no claim on another ring meanwhile (it waits for the thieves of this one).
    #[cold]
    unsafe fn grow(&self, tail: u32, at_least: u32) -> u32 {
        // Before the freeze: a panic while frozen would leave the thieves at `Busy` for ever. So the limit is checked and the
        // new array made here. Only the owner stores `mask`.
        let capacity = self.mask.load(Relaxed) + 1;
        assert!(capacity < RING_LIMIT && at_least <= RING_LIMIT, "more than {RING_LIMIT} jobs queued on one ring");
        let new_capacity = (2 * capacity).max(at_least.next_power_of_two());
        let new_mask = new_capacity - 1;
        let new = alloc_slots::<J>(new_capacity);
        // Freeze. Wait until no claim is in flight (`steal == real`; it takes the reads of the claimed slots, as many writes
        // to the thief's own ring, and a CAS: a thief never waits while it holds a claim), then set `steal` to `real + 1`:
        // thieves read it as `Busy` and touch no slot, and no claim can begin until we unfreeze.
        let backoff = Backoff::new();
        let real = loop {
            let prev = self.head.load(Acquire);
            let (steal, real) = unpack(prev);
            if steal != real {
                backoff.snooze();
                continue;
            }
            // Acquire: the last thief's read of its slots happens before we move the slots.
            if self.head.compare_exchange_weak(prev, pack(real.wrapping_add(1), real), Acquire, Relaxed).is_ok() {
                break real;
            }
        };
        let old_mask = capacity - 1;
        let old = self.slots.load(Relaxed);
        let mut i = real;
        while i != tail {
            // SAFETY: slots `real..tail` hold published jobs, and the ring is frozen: no thief
            // reads them. Each job is moved once, from the old array to the new one, which only
            // this thread knows.
            unsafe { write_slot(new, new_mask, i, read_slot(old, old_mask, i)) };
            i = i.wrapping_add(1);
        }
        // Relaxed: the unfreeze below publishes them.
        self.slots.store(new, Relaxed);
        self.mask.store(new_mask, Relaxed);
        // SAFETY: from `alloc_slots(capacity)`; no thief reads it (frozen, and a later claim
        // reads the new array), and its jobs moved out above.
        unsafe { free_slots(old, capacity) };
        // Unfreeze. Release: a claim that reads this value, or a later one, sees the new array.
        self.head.store(pack(real, real), Release);
        new_mask
    }

    /// Take the oldest job, as the owner. `None` only if the ring holds no job; never waits for a thief.
    ///
    /// # Safety
    /// As for [`push`](Self::push).
    pub(crate) unsafe fn pop(&self) -> Option<J> {
        // Only this thread stores `tail`: the jobs up to it are all there are.
        let tail = self.tail.load(Relaxed);
        let mut prev = self.head.load(Acquire);
        let real = loop {
            let (steal, real) = unpack(prev);
            if real == tail {
                // No job past the real head. Those a thief has claimed are the thief's.
                return None;
            }
            let next_real = real.wrapping_add(1);
            // At rest: both heads move, the job is ours in one step (no thief can claim it after this, and only we write
            // slots). Under a thief's claim (the ring is never frozen here: only this thread freezes it): `real` alone, the
            // thief's release takes `steal` to wherever `real` is by then.
            let next = if steal == real { pack(next_real, next_real) } else { pack(steal, next_real) };
            // AcqRel: `Release`, because a thief's claim may read this value, and must see the slot array through it (module
            // docs); `Acquire` as for every read of `head`.
            match self.head.compare_exchange_weak(prev, next, AcqRel, Acquire) {
                Ok(_) => break real,
                Err(actual) => prev = actual,
            }
        };
        let mask = self.mask.load(Relaxed);
        let slots = self.slots.load(Relaxed);
        // SAFETY: the CAS moved `real` past this slot, from a value below `tail`: it holds a published job that no thief can
        // claim any more, and a claim in flight ends before it (it was made when `real` was at or before this slot). Only the
        // owner writes slots or replaces the array, and that is this thread.
        Some(unsafe { read_slot(slots, mask, real) })
    }

    /// Release a claim made at `steal`: the steal head catches up with the real head, wherever the owner's pops took it.
    fn release(&self, steal: u32, claimed_to: u32) {
        let mut prev = pack(steal, claimed_to);
        loop {
            let (_, real) = unpack(prev);
            // Only the owner's pop writes `head` under our claim, and it leaves `steal` alone: thieves back off and the freeze
            // waits. So a failure is a pop (or a spurious one), and the next value has the same `steal`.
            // Release: the owner reuses the slots, or replaces the array, only after our reads of them.
            match self.head.compare_exchange_weak(prev, pack(real, real), AcqRel, Acquire) {
                Ok(_) => return,
                Err(actual) => prev = actual,
            }
        }
    }

    /// Take the oldest job, as a thief.
    pub(crate) fn steal(&self) -> Pop<J> {
        let mut prev = self.head.load(Acquire);
        let real = loop {
            let (steal, real) = unpack(prev);
            if steal != real {
                return Pop::Busy;
            }
            let tail = self.tail.load(Acquire);
            if real == tail {
                return Pop::Empty;
            }
            // Claim the job: `real` moves on, `steal` stays, so the owner keeps off the slot
            // and cannot grow the ring until we release it.
            let next = pack(steal, real.wrapping_add(1));
            match self.head.compare_exchange_weak(prev, next, AcqRel, Acquire) {
                Ok(_) => break real,
                Err(actual) => prev = actual,
            }
        };
        // After the claim: the array that holds `real`. Every value of `head` a claim can read
        // was written after the last unfreeze by a thread that saw it (the owner, or a thief
        // that claimed then released), so the claim's `Acquire` orders the array's replacement
        // before these loads, and no replacement happens until we release.
        let mask = self.mask.load(Relaxed);
        let slots = self.slots.load(Relaxed);
        // SAFETY: the CAS above claimed `real`, a slot the owner published (`real != tail`
        // was checked) in this array, and `steal` stays behind `real` until this read is done,
        // so the owner neither overwrites the slot nor replaces the array meanwhile; its pops take later slots.
        let job = unsafe { read_slot(slots, mask, real) };
        self.release(real, real.wrapping_add(1));
        Pop::Taken(job)
    }

    /// As the owner of `dst`: room there for `want` more jobs past its `tail`, grown if need be. Returns `dst`'s tail and the jobs
    /// that fit (fewer than `want` only at the ring's limit).
    ///
    /// # Safety
    /// As for [`grow`](Self::grow).
    unsafe fn reserve(&self, want: u32) -> (u32, u32) {
        // Acquire: a thief's release of `steal` happens before we write its slots again.
        let (steal, _) = unpack(self.head.load(Acquire));
        // Only this thread stores `tail` and `mask`.
        let tail = self.tail.load(Relaxed);
        let mut mask = self.mask.load(Relaxed);
        // Slots that hold a job, or that a thief may still read. `steal` only moves forward: by the time we write, no more.
        let used = tail.wrapping_sub(steal);
        let needed = used.saturating_add(want).min(RING_LIMIT);
        if needed > mask + 1 {
            // SAFETY: the caller's contract. `mask + 1 < needed <= RING_LIMIT`, so the limit holds.
            mask = unsafe { self.grow(tail, needed) };
        }
        (tail, mask + 1 - used)
    }

    /// Take half of the jobs, rounded up, as a thief: the oldest is returned, the others go to `dst`, in order, behind what it holds.
    ///
    /// # Safety
    /// The caller is the owner of `dst` (as for [`push`](Self::push)), and `dst` is not this ring.
    pub(crate) unsafe fn steal_half_into(&self, dst: &Self) -> Pop<J> {
        let mut prev = self.head.load(Acquire);
        let (steal, real) = unpack(prev);
        if steal != real {
            return Pop::Busy;
        }
        // Acquire, here and in the loop: `tail` no older than the `real` just read. Whoever wrote that `real` had read a
        // `tail` at or past it with `Acquire` (or was the owner), and wrote `head` with `Release`.
        let available = self.tail.load(Acquire).wrapping_sub(real);
        if available == 0 {
            return Pop::Empty;
        }
        // Room in our ring first, while we hold no claim: growing it waits for its thieves, and one of them may be the owner
        // of this ring, waiting in its own `grow` for our claim to end.
        // SAFETY: we are the owner of `dst` and hold no claim.
        let (dst_tail, room) = unsafe { dst.reserve(available - available / 2 - 1) };
        let (first, n) = loop {
            let (steal, real) = unpack(prev);
            if steal != real {
                return Pop::Busy;
            }
            let available = self.tail.load(Acquire).wrapping_sub(real);
            if available == 0 {
                return Pop::Empty;
            }
            // Half, rounded up: one to return and the rest for `dst`, as far as the room made above goes. (The ring may have
            // filled since; then this takes less than half.)
            let n = (available - available / 2).min(room + 1);
            // Claim them: `real` moves past all of them in one step, `steal` stays, so the owner keeps off the slots and
            // cannot grow the ring until we release them, and other thieves see `Busy`.
            match self.head.compare_exchange_weak(prev, pack(steal, real.wrapping_add(n)), AcqRel, Acquire) {
                Ok(_) => break (real, n),
                Err(actual) => prev = actual,
            }
        };
        // After the claim, as in `steal`: the array that holds the claimed jobs. The claim's `Acquire` read a value of `head`
        // written at or after the last unfreeze, with `Release`, by a thread that had seen that unfreeze: so these loads see
        // the array of that unfreeze, and no replacement happens until we release. Loaded before the claim, they could name
        // an array the owner has freed since.
        let mask = self.mask.load(Relaxed);
        let slots = self.slots.load(Relaxed);
        // SAFETY: the CAS claimed `first..first + n`, slots the owner published (`n <= tail - first`) in this array, and
        // `steal` stays at `first` until the release below: the owner neither overwrites them nor replaces the array, its
        // pops take slots from `first + n` on, and no other thief claims anything.
        let job = unsafe { read_slot(slots, mask, first) };
        if n > 1 {
            // Our own ring: only this thread stores its `slots` and `mask`, and `reserve` was the last to do so.
            let dst_mask = dst.mask.load(Relaxed);
            let dst_slots = dst.slots.load(Relaxed);
            for i in 1..n {
                // SAFETY: the read as above. The write: `reserve` found `room >= n - 1` slots past `dst_tail` that neither
                // hold a job nor are read by a thief of `dst`, in the array that is still current; nobody sees them until
                // `dst`'s `tail` moves, below.
                unsafe {
                    let job = read_slot(slots, mask, first.wrapping_add(i));
                    write_slot(dst_slots, dst_mask, dst_tail.wrapping_add(i - 1), job);
                }
            }
            // Publish them in our ring, as `push` does. Before the release: the jobs are never out of both rings' counts.
            dst.tail.store(dst_tail.wrapping_add(n - 1), Release);
        }
        self.release(first, first.wrapping_add(n));
        Pop::Taken(job)
    }

    /// Jobs queued and not claimed (approximate while other threads run).
    pub(crate) fn len(&self) -> usize {
        let (_, real) = unpack(self.head.load(Acquire));
        let tail = self.tail.load(Acquire);
        tail.wrapping_sub(real) as usize
    }
}

impl<J> Drop for Ring<J> {
    fn drop(&mut self) {
        // Exclusive access: no claim or growth is in flight.
        while let Pop::Taken(job) = self.steal() {
            drop(job);
        }
        let capacity = self.mask.load(Relaxed) + 1;
        // SAFETY: the current array, from `alloc_slots(capacity)`; its jobs were taken above,
        // and nothing uses the ring after `drop`.
        unsafe { free_slots(self.slots.load(Relaxed), capacity) };
    }
}

// ===== The safe interface: one owner, many stealers =====

/// A ring of `capacity` jobs at first, as its two ends. It grows when it is full, and never shrinks.
///
/// The jobs still queued are dropped with the last of the owner and its stealers.
///
/// # Panics
/// If `capacity` is not a power of two from [`MIN_RING`] to [`MAX_RING`].
pub fn ring<J>(capacity: usize) -> (Owner<J>, Stealer<J>) {
    let ring = Arc::new(Ring::new(capacity));
    (Owner { ring: ring.clone(), not_sync: PhantomData }, Stealer { ring })
}

/// The end of a ring that one thread at a time holds: it pushes, and takes the oldest job. `Send`, not `Sync`, not `Clone`.
pub struct Owner<J> {
    ring: Arc<Ring<J>>,
    /// The owner's operations take `&self` and must not run on two threads at once.
    not_sync: PhantomData<Cell<()>>,
}

impl<J> Owner<J> {
    /// Queue `job` behind the others. Never fails: a full ring grows (it waits for a thief in the middle of taking jobs).
    ///
    /// # Panics
    /// If the ring already holds 2^30 jobs.
    #[inline]
    pub fn push(&self, job: J) {
        // SAFETY: an `Owner` is the only one of its ring (`ring` makes one, and it is not `Clone`), and it is not `Sync`: no
        // other thread runs an owner's operation at the same time.
        unsafe { self.ring.push(job) }
    }

    /// Take the oldest job. `None` only if no job is left that a thief has not already claimed; it never waits for a thief.
    #[inline]
    pub fn pop(&self) -> Option<J> {
        // SAFETY: as in `push`.
        unsafe { self.ring.pop() }
    }

    /// Jobs queued. Thieves may take some meanwhile.
    #[inline]
    pub fn len(&self) -> usize {
        self.ring.len()
    }

    /// Whether no job is queued.
    #[inline]
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// One more stealer of this ring.
    pub fn stealer(&self) -> Stealer<J> {
        Stealer { ring: self.ring.clone() }
    }
}

impl<J> fmt::Debug for Owner<J> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Owner").field("len", &self.len()).finish()
    }
}

/// The end of a ring that every thread may hold: it takes jobs from the front. `Clone`, `Send` and `Sync`.
pub struct Stealer<J> {
    ring: Arc<Ring<J>>,
}

impl<J> Stealer<J> {
    /// Take half of the jobs, rounded up, in one step: the oldest is returned to run, the others are queued in `into`, in
    /// order, behind what it holds. `into` grows if they do not fit.
    ///
    /// [`Pop::Busy`] if another thief is in the middle of taking jobs from this ring, or its owner is growing it: there may be
    /// jobs, look again soon. [`Pop::Empty`] also if `into` is the owner of this very ring.
    pub fn steal_half_into(&self, into: &Owner<J>) -> Pop<J> {
        if Arc::ptr_eq(&self.ring, &into.ring) {
            return Pop::Empty;
        }
        // SAFETY: `into` is the only owner of its ring and is not `Sync` (as in `Owner::push`), and it is another ring.
        unsafe { self.ring.steal_half_into(&into.ring) }
    }

    /// Take the oldest job alone.
    pub fn steal(&self) -> Pop<J> {
        self.ring.steal()
    }

    /// Jobs queued and not claimed (approximate while other threads run).
    #[inline]
    pub fn len(&self) -> usize {
        self.ring.len()
    }

    /// Whether no job is queued (approximate while other threads run).
    #[inline]
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }
}

impl<J> Clone for Stealer<J> {
    fn clone(&self) -> Self {
        Self { ring: self.ring.clone() }
    }
}

impl<J> fmt::Debug for Stealer<J> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Stealer").field("len", &self.len()).finish()
    }
}
