//! The state machine of a task, the same for every future.
//!
//! One word holds the flags below and, above them, the count of runnables, wakers and abort handles. The join handle is not counted:
//! the `HANDLE` flag stands for it. The word also says who may touch the stage (the future or the output):
//!
//! - whoever holds the one [`Runnable`], or runs it (`RUNNING`), has the future;
//! - after `COMPLETED`, whoever sets `CLOSED` has the output;
//! - a closed task has neither, once it is neither scheduled nor running.

use std::cell::UnsafeCell;
use std::mem::ManuallyDrop;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::process::abort;
use std::ptr::{self, NonNull};
use std::sync::Arc;
use std::sync::atomic::{AtomicPtr, AtomicUsize, Ordering};
use std::task::{Context, Poll, RawWaker, RawWakerVTable, Waker};

use crate::Schedule;

/// A runnable exists, or the task was woken while it runs and will be scheduled again after the poll.
pub(crate) const SCHEDULED: usize = 1 << 0;
/// The future is being polled.
pub(crate) const RUNNING: usize = 1 << 1;
/// The future returned or panicked; the output is stored.
pub(crate) const COMPLETED: usize = 1 << 2;
/// Cancelled, or the output was taken or dropped.
pub(crate) const CLOSED: usize = 1 << 3;
/// The join handle exists.
pub(crate) const HANDLE: usize = 1 << 4;
/// `awaiter` holds the waker of whoever awaits the join handle.
const AWAITER: usize = 1 << 5;
/// The join handle is storing a waker.
const REGISTERING: usize = 1 << 6;
/// Somebody is taking the waker out.
const NOTIFYING: usize = 1 << 7;
/// One runnable, waker or abort handle.
const REFERENCE: usize = 1 << 8;

/// What depends on the type of the future. All of them take a live task made with that type (see `cell`).
pub(crate) struct Vtable {
    pub(crate) poll: unsafe fn(NonNull<Header>, &mut Context<'_>) -> Poll<()>,
    pub(crate) clear: unsafe fn(NonNull<Header>),
    pub(crate) take_output: unsafe fn(NonNull<Header>, *mut ()),
    pub(crate) dealloc: unsafe fn(NonNull<Header>),
}

pub(crate) struct Header {
    state: AtomicUsize,
    /// Touched only by the holder of `REGISTERING` or `NOTIFYING`.
    awaiter: UnsafeCell<Option<Waker>>,
    vtable: &'static Vtable,
    schedule: Arc<dyn Schedule>,
    id: u64,
}

impl Header {
    /// A task with its one runnable and its join handle.
    pub(crate) fn scheduled(id: u64, schedule: Arc<dyn Schedule>, vtable: &'static Vtable) -> Self {
        Self::new(SCHEDULED | HANDLE | REFERENCE, id, schedule, vtable)
    }

    fn new(state: usize, id: u64, schedule: Arc<dyn Schedule>, vtable: &'static Vtable) -> Self {
        Self { state: AtomicUsize::new(state), awaiter: UnsafeCell::new(None), vtable, schedule, id }
    }

    pub(crate) fn id(&self) -> u64 {
        self.id
    }

    /// Whether the task ended and its future is gone.
    pub(crate) fn is_finished(&self) -> bool {
        let state = self.state.load(Ordering::Acquire);
        state & (CLOSED | COMPLETED) != 0 && state & (SCHEDULED | RUNNING) == 0
    }

    /// Changes the state with `change`, or leaves it if that gives `None`. Returns the state before.
    fn update(&self, change: impl Fn(usize) -> Option<usize>) -> Result<usize, usize> {
        let mut state = self.state.load(Ordering::Acquire);
        while let Some(new) = change(state) {
            match self.state.compare_exchange_weak(state, new, Ordering::AcqRel, Ordering::Acquire) {
                Ok(_) => return Ok(state),
                Err(actual) => state = actual,
            }
        }
        Err(state)
    }

    /// Takes the waker of whoever awaits the task.
    fn take_awaiter(&self) -> Option<Waker> {
        let state = self.state.fetch_or(NOTIFYING, Ordering::AcqRel);
        // Someone else notifies, or the handle is registering: it will see `NOTIFYING` and wake itself.
        if state & (NOTIFYING | REGISTERING) != 0 {
            return None;
        }
        // SAFETY: this thread set `NOTIFYING`, and nobody was registering: the cell is its own.
        let waker = unsafe { (*self.awaiter.get()).take() };
        self.state.fetch_and(!NOTIFYING & !AWAITER, Ordering::Release);
        waker
    }

    fn notify(&self) {
        if let Some(waker) = self.take_awaiter() {
            wake(waker);
        }
    }

    /// Stores the waker of whoever awaits the task. Only the join handle calls it, one call at a time.
    fn register(&self, waker: &Waker) {
        // Before anything is changed: it is the awaiter's code, and may panic.
        let new = waker.clone();
        // The update of a state that is being notified changes nothing: wake at once instead.
        if self.update(|state| (state & NOTIFYING == 0).then_some(state | REGISTERING)).is_err() {
            waker.wake_by_ref();
            return;
        }
        // The old waker is dropped at the end, after the flags are settled: its destructor may run anything.
        // SAFETY: this thread set `REGISTERING`, and nobody was notifying: the cell is its own.
        let _old = unsafe { (*self.awaiter.get()).replace(new) };
        let mut state = self.state.load(Ordering::Acquire);
        // The waker just stored, if a notification came meanwhile: it is ours to deliver.
        let mut missed = None;
        loop {
            if state & NOTIFYING != 0 && missed.is_none() {
                // SAFETY: the notifier saw `REGISTERING` and left the cell to this thread.
                missed = unsafe { (*self.awaiter.get()).take() };
            }
            let settled = state & !NOTIFYING & !REGISTERING;
            let new = if missed.is_none() { settled | AWAITER } else { settled & !AWAITER };
            match self.state.compare_exchange_weak(state, new, Ordering::AcqRel, Ordering::Acquire) {
                Ok(_) => break,
                Err(actual) => state = actual,
            }
        }
        if let Some(waker) = missed {
            wake(waker);
        }
    }
}

/// Wakes, and goes on if that panics: a task must reach its next state whatever its awaiter does.
fn wake(waker: Waker) {
    // In two steps: if waking took the waker along and panicked, a waker whose destructor panics too would abort the process.
    let _ = catch_unwind(AssertUnwindSafe(|| waker.wake_by_ref()));
    let _ = catch_unwind(AssertUnwindSafe(|| drop(waker)));
}

/// The waker of a task is a pointer to its header. A `static`, so every waker of every task has the same vtable address and
/// `will_wake` works.
static WAKER: RawWakerVTable = RawWakerVTable::new(clone_waker, wake_waker, wake_waker_by_ref, drop_waker);

fn raw_waker(ptr: NonNull<Header>) -> RawWaker {
    RawWaker::new(ptr.as_ptr().cast_const().cast(), &WAKER)
}

/// The task behind a waker's data pointer.
///
/// # Safety
/// `data` comes from [`raw_waker`].
unsafe fn from_data(data: *const ()) -> NonNull<Header> {
    // SAFETY: `raw_waker` made it from a non-null pointer.
    unsafe { NonNull::new_unchecked(data.cast_mut().cast()) }
}

unsafe fn clone_waker(data: *const ()) -> RawWaker {
    // SAFETY: the data of a live waker, which counts as a reference.
    let ptr = unsafe { from_data(data) };
    // SAFETY: as above.
    unsafe { add_reference(ptr) };
    raw_waker(ptr)
}

unsafe fn wake_waker(data: *const ()) {
    // SAFETY: the waker is consumed: it is used here, and then given up.
    unsafe {
        wake_waker_by_ref(data);
        drop_waker(data);
    }
}

unsafe fn wake_waker_by_ref(data: *const ()) {
    // SAFETY: the data of a live waker.
    let ptr = unsafe { from_data(data) };
    // SAFETY: as above.
    let header = unsafe { ptr.as_ref() };
    let woken = header.update(|state| {
        if state & (COMPLETED | CLOSED) != 0 {
            return None;
        }
        // Scheduled already: the unchanged write still publishes this thread's memory to the poll that comes. While the task runs, the
        // runner schedules it again itself. Otherwise the new runnable needs a reference.
        Some(if state & (SCHEDULED | RUNNING) == 0 { (state | SCHEDULED) + REFERENCE } else { state | SCHEDULED })
    });
    if let Ok(state) = woken
        && state & (SCHEDULED | RUNNING) == 0
    {
        check_overflow(state);
        // SAFETY: the update made this thread the one that schedules, and counted the runnable. The caller's waker keeps the task.
        unsafe { schedule(ptr) };
    }
}

unsafe fn drop_waker(data: *const ()) {
    // SAFETY: the waker is given up, with its reference.
    unsafe { release_waker(from_data(data)) };
}

fn check_overflow(state: usize) {
    if state > isize::MAX as usize {
        abort();
    }
}

/// Counts one more reference.
///
/// # Safety
/// The task is live, held by another reference or its join handle.
pub(crate) unsafe fn add_reference(ptr: NonNull<Header>) {
    // SAFETY: the caller's contract. Relaxed, as for any count that is only incremented.
    check_overflow(unsafe { ptr.as_ref() }.state.fetch_add(REFERENCE, Ordering::Relaxed));
}

/// Hands the runnable, already counted, to the executor.
///
/// # Safety
/// The task is live, and this thread is the one that set `SCHEDULED` or runs the task that was woken.
unsafe fn schedule(ptr: NonNull<Header>) {
    // The runnable may be run and dropped, and the task freed, before `schedule` returns: keep the schedule itself.
    // SAFETY: the caller's contract.
    let to = Arc::clone(&unsafe { ptr.as_ref() }.schedule);
    to.schedule(Runnable(ptr));
}

/// Gives up the reference of a waker or an abort handle. If it was the last one of a task that nobody awaits and nobody can wake, the
/// task is scheduled once more, cancelled, so that its future is dropped where it belongs.
///
/// # Safety
/// The reference is the caller's, and not used again.
pub(crate) unsafe fn release_waker(ptr: NonNull<Header>) {
    // SAFETY: the reference keeps the task until it is given up here.
    let header = unsafe { ptr.as_ref() };
    let left = header.state.fetch_sub(REFERENCE, Ordering::AcqRel) - REFERENCE;
    if left & (!(REFERENCE - 1) | HANDLE) != 0 {
        return;
    }
    if left & (COMPLETED | CLOSED) == 0 {
        header.state.store(SCHEDULED | CLOSED | REFERENCE, Ordering::Release);
        // SAFETY: no other reference exists, so this thread may schedule; the store counted the runnable.
        unsafe { schedule(ptr) };
    } else {
        // SAFETY: nothing refers to the task, and its stage is empty (a closed task that is not scheduled).
        unsafe { (header.vtable.dealloc)(ptr) };
    }
}

/// Gives up the reference of a runnable whose task is completed or closed.
///
/// # Safety
/// As [`release_waker`].
unsafe fn release_runnable(ptr: NonNull<Header>) {
    // SAFETY: the caller's contract. The task is completed or closed, so this never schedules.
    unsafe { release_waker(ptr) };
}

/// Cancels the task. Its future is dropped by the executor, never by the caller.
///
/// # Safety
/// The task is live.
pub(crate) unsafe fn cancel(ptr: NonNull<Header>) {
    // SAFETY: the caller's contract.
    let header = unsafe { ptr.as_ref() };
    let cancelled = header.update(|state| {
        if state & (COMPLETED | CLOSED) != 0 {
            None
        } else if state & (SCHEDULED | RUNNING) == 0 {
            Some((state | SCHEDULED | CLOSED) + REFERENCE)
        } else {
            Some(state | CLOSED)
        }
    });
    if let Ok(state) = cancelled
        && state & (SCHEDULED | RUNNING) == 0
    {
        check_overflow(state);
        // SAFETY: the update made this thread the one that schedules, and counted the runnable.
        unsafe { schedule(ptr) };
    }
    // The awaiter is woken once the future is gone, by whoever drops it.
}

/// The join handle goes: the task runs on without it.
///
/// # Safety
/// Called once, by the handle, which is not used again.
pub(crate) unsafe fn detach(ptr: NonNull<Header>) {
    // SAFETY: the handle keeps the task until the flag is cleared below.
    let header = unsafe { ptr.as_ref() };
    // Dropped at the end, after the last use of the task: its destructor may run anything.
    let _awaiter = header.take_awaiter();
    let mut state = header.state.load(Ordering::Acquire);
    loop {
        if state & COMPLETED != 0 && state & CLOSED == 0 {
            // Nobody will take the output.
            match header.state.compare_exchange_weak(state, state | CLOSED, Ordering::AcqRel, Ordering::Acquire) {
                Ok(_) => {
                    // SAFETY: closing a completed task gives this thread the output.
                    unsafe { (header.vtable.clear)(ptr) };
                    state |= CLOSED;
                }
                Err(actual) => state = actual,
            }
            continue;
        }
        // Nobody is left to wake an unfinished task: schedule it once, cancelled, to drop its future.
        let last = state & !(REFERENCE - 1) == 0;
        let new = if last && state & CLOSED == 0 { SCHEDULED | CLOSED | REFERENCE } else { state & !HANDLE };
        match header.state.compare_exchange_weak(state, new, Ordering::AcqRel, Ordering::Acquire) {
            Ok(_) if !last => return,
            // SAFETY: no reference is left, so this thread may schedule; the new state counted the runnable.
            Ok(_) if state & CLOSED == 0 => return unsafe { schedule(ptr) },
            // SAFETY: no reference and no handle is left, and a closed task that is not scheduled has an empty stage.
            Ok(_) => return unsafe { (header.vtable.dealloc)(ptr) },
            Err(actual) => state = actual,
        }
    }
}

/// What the join handle finds.
pub(crate) enum Joined {
    /// The output was moved to the caller.
    Output,
    /// The task was cancelled, and its future is gone.
    Cancelled,
}

/// Polls for the end of the task, moving the output to `into`.
///
/// # Safety
/// Called by the join handle, one call at a time and never after it was ready. `into` is what `Vtable::take_output` asks for.
pub(crate) unsafe fn poll_join(ptr: NonNull<Header>, into: *mut (), cx: &mut Context<'_>) -> Poll<Joined> {
    // SAFETY: the handle keeps the task.
    let header = unsafe { ptr.as_ref() };
    let mut state = header.state.load(Ordering::Acquire);
    loop {
        let ended = state & COMPLETED != 0 || state & CLOSED != 0 && state & (SCHEDULED | RUNNING) == 0;
        if !ended {
            header.register(cx.waker());
            // It may have ended just before the waker was in place.
            state = header.state.load(Ordering::Acquire);
            if state & COMPLETED == 0 && (state & CLOSED == 0 || state & (SCHEDULED | RUNNING) != 0) {
                return Poll::Pending;
            }
            continue;
        }
        if state & CLOSED != 0 {
            return Poll::Ready(Joined::Cancelled);
        }
        match header.state.compare_exchange_weak(state, state | CLOSED, Ordering::AcqRel, Ordering::Acquire) {
            Ok(_) => {
                // SAFETY: closing a completed task gives this thread the output; `into` is the caller's.
                unsafe { (header.vtable.take_output)(ptr, into) };
                return Poll::Ready(Joined::Output);
            }
            Err(actual) => state = actual,
        }
    }
}

/// A task that is ready to be polled. It exists only while the task is scheduled, and there is never more than one.
///
/// Dropping it cancels the task and drops its future on the spot.
pub struct Runnable(NonNull<Header>);

// SAFETY: a runnable gives access to the future, which is `Send` or guards itself (`cell::allocate`); the header is shared by design.
unsafe impl Send for Runnable {}
// SAFETY: a shared runnable only gives the id.
unsafe impl Sync for Runnable {}

impl Runnable {
    /// # Safety
    /// The task counts this runnable, and it is `SCHEDULED`.
    pub(crate) unsafe fn from_ptr(ptr: NonNull<Header>) -> Self {
        Self(ptr)
    }

    /// The id the task was made with.
    pub fn id(&self) -> u64 {
        // SAFETY: the runnable is a reference to the task.
        unsafe { self.0.as_ref() }.id
    }

    /// Hands the task to its [`Schedule`].
    pub fn schedule(self) {
        let this = ManuallyDrop::new(self);
        // SAFETY: the task is live and scheduled, and its runnable is given on, not used again here.
        unsafe { schedule(this.0) };
    }

    /// Polls the future once. A panic in it becomes the task's output. If the task was woken meanwhile it is scheduled again, and the
    /// answer is `true`.
    pub fn run(self) -> bool {
        let ptr = ManuallyDrop::new(self).0;
        // SAFETY: the runnable's reference keeps the task until it is released or given on below.
        let header = unsafe { ptr.as_ref() };
        if header.update(|state| (state & CLOSED == 0).then_some(state & !SCHEDULED | RUNNING)).is_err() {
            // Cancelled before it ran.
            // SAFETY: this is the runnable, given up here.
            unsafe { discard(ptr) };
            return false;
        }
        // The runnable's own reference stands in for the waker's: it is not dropped.
        // SAFETY: `raw_waker` pairs the task's pointer with the vtable made for it.
        let waker = ManuallyDrop::new(unsafe { Waker::from_raw(raw_waker(ptr)) });
        // SAFETY: this thread set `RUNNING` on a task that is neither completed nor closed: the future is there, and its own.
        let polled = unsafe { (header.vtable.poll)(ptr, &mut Context::from_waker(&waker)) };
        if polled.is_ready() {
            // SAFETY: the poll stored the output, and this thread is still `RUNNING`.
            unsafe { complete(ptr) };
            return false;
        }
        let mut state = header.state.load(Ordering::Acquire);
        let mut cleared = false;
        loop {
            if state & CLOSED != 0 && !cleared {
                // Cancelled while it ran: whoever did it left the future to this thread.
                // SAFETY: still `RUNNING`.
                unsafe { (header.vtable.clear)(ptr) };
                cleared = true;
            }
            let new = if state & CLOSED != 0 { state & !RUNNING & !SCHEDULED } else { state & !RUNNING };
            match header.state.compare_exchange_weak(state, new, Ordering::AcqRel, Ordering::Acquire) {
                Ok(_) => break,
                Err(actual) => state = actual,
            }
        }
        // SAFETY: the runnable's reference is still this thread's, and each branch gives it away once.
        unsafe {
            if state & CLOSED != 0 {
                finish(ptr);
                false
            } else if state & SCHEDULED != 0 {
                let to = Arc::clone(&header.schedule);
                to.reschedule(Runnable(ptr));
                true
            } else {
                release_waker(ptr);
                false
            }
        }
    }
}

/// The future returned: publishes the output, or drops it if nobody will take it.
///
/// # Safety
/// The caller holds `RUNNING` and the runnable's reference, which is given up.
unsafe fn complete(ptr: NonNull<Header>) {
    // SAFETY: the caller's reference keeps the task.
    let header = unsafe { ptr.as_ref() };
    // A cancellation that came during this last poll came too late: the output is kept.
    let done = |state: usize| {
        let ended = state & !RUNNING & !SCHEDULED & !CLOSED | COMPLETED;
        Some(if state & HANDLE == 0 { ended | CLOSED } else { ended })
    };
    if let Ok(state) = header.update(done)
        && state & HANDLE == 0
    {
        // SAFETY: this thread closed the completed task: the output is its own.
        unsafe { (header.vtable.clear)(ptr) };
    }
    // SAFETY: the caller's contract.
    unsafe { finish(ptr) };
}

/// The runnable of a cancelled task goes: drops the future.
///
/// # Safety
/// The caller has the runnable of a closed task, which is given up.
unsafe fn discard(ptr: NonNull<Header>) {
    // SAFETY: the runnable keeps the task, and holding it makes the future this thread's.
    let header = unsafe { ptr.as_ref() };
    // SAFETY: as above.
    unsafe { (header.vtable.clear)(ptr) };
    header.state.fetch_and(!SCHEDULED, Ordering::AcqRel);
    // SAFETY: the caller's contract.
    unsafe { finish(ptr) };
}

/// The future is gone: tells the executor, then whoever awaits the task, and gives up the reference.
///
/// # Safety
/// The task is completed or closed, neither scheduled nor running, and the caller's reference is given up.
unsafe fn finish(ptr: NonNull<Header>) {
    // SAFETY: the reference keeps the task until it is released below.
    let header = unsafe { ptr.as_ref() };
    header.schedule.release(header.id);
    header.notify();
    // SAFETY: the caller's contract.
    unsafe { release_runnable(ptr) };
}

impl Drop for Runnable {
    fn drop(&mut self) {
        // SAFETY: the runnable is a reference to the task.
        let header = unsafe { self.0.as_ref() };
        // Closed already is fine too.
        header.state.fetch_or(CLOSED, Ordering::AcqRel);
        // SAFETY: this is the runnable of a closed task, not used again.
        unsafe { discard(self.0) };
    }
}

/// A place for one [`Runnable`] that is filled and emptied without a lock, from any thread: the task that a worker runs next, which
/// a shutdown on another thread can take away.
///
/// What is still in it when it is dropped is dropped with it, which cancels that task.
pub struct Slot(AtomicPtr<Header>);

impl Slot {
    /// An empty slot.
    pub const fn new() -> Self {
        Self(AtomicPtr::new(ptr::null_mut()))
    }

    /// Puts `task` in, or nothing, and gives back what was there.
    pub fn replace(&self, task: Option<Runnable>) -> Option<Runnable> {
        // The slot takes the runnable's place as the owner of its reference.
        let new = task.map_or(ptr::null_mut(), |task| ManuallyDrop::new(task).0.as_ptr());
        let old = NonNull::new(self.0.swap(new, Ordering::SeqCst))?;
        // SAFETY: a pointer in the slot is a runnable that was put there, of a task that counts it and is scheduled; the swap
        // took it out, so this thread alone has it, once.
        Some(unsafe { Runnable::from_ptr(old) })
    }

    /// Takes out what is there. An empty slot costs a load.
    pub fn take(&self) -> Option<Runnable> {
        if self.0.load(Ordering::SeqCst).is_null() { None } else { self.replace(None) }
    }
}

impl Default for Slot {
    fn default() -> Self {
        Self::new()
    }
}

impl Drop for Slot {
    fn drop(&mut self) {
        drop(self.take());
    }
}

impl std::fmt::Debug for Slot {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Slot").field("is_empty", &self.0.load(Ordering::SeqCst).is_null()).finish()
    }
}

impl std::fmt::Debug for Runnable {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Runnable").field("id", &self.id()).finish()
    }
}
