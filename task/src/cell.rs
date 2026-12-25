//! The part of a task that knows the type of its future: the allocation, and the four functions of the vtable.

use std::cell::UnsafeCell;
use std::future::{Future, Pending};
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::pin::Pin;
use std::ptr::NonNull;
use std::sync::Arc;
use std::task::{Context, Poll};

use crate::raw::{Header, Runnable, Vtable};
use crate::{JoinError, JoinHandle, Runnable as Task, Schedule};

/// What a task holds besides its header.
enum Stage<F: Future> {
    /// The future, pinned: it stays here until it is dropped in place.
    Future(F),
    /// What it returned, until the join handle takes it.
    Output(Result<F::Output, JoinError>),
    /// Neither: cancelled, or the output was taken.
    Empty,
}

/// The allocation. `repr(C)` puts the header first, so a pointer to the cell is a pointer to its header.
#[repr(C)]
struct Cell<F: Future> {
    header: Header,
    /// Reached only by the thread that the state word allows (see `raw`).
    stage: UnsafeCell<Stage<F>>,
}

impl<F: Future> Cell<F> {
    const VTABLE: &'static Vtable = &Vtable { poll: poll::<F>, clear: clear::<F>, take_output: take_output::<F>, dealloc: dealloc::<F> };
}

/// The stage of the task at `ptr`.
///
/// # Safety
/// `ptr` is a live task made with this `F`.
unsafe fn stage<F: Future>(ptr: NonNull<Header>) -> *mut Stage<F> {
    // SAFETY: the pointer came from `Box<Cell<F>>`, so it covers the whole cell; only a shared borrow of the `UnsafeCell` is made.
    unsafe { UnsafeCell::raw_get(&raw const (*ptr.cast::<Cell<F>>().as_ptr()).stage) }
}

/// Polls the future. When it is done, or panicked, replaces it with its output.
///
/// # Safety
/// As [`stage`], and the caller holds the `RUNNING` flag, with the future still there.
unsafe fn poll<F: Future>(ptr: NonNull<Header>, cx: &mut Context<'_>) -> Poll<()> {
    // SAFETY: the caller's contract.
    let stage = unsafe { stage::<F>(ptr) };
    let polled = catch_unwind(AssertUnwindSafe(|| {
        // SAFETY: `RUNNING` makes this the only access to the stage.
        let Stage::Future(future) = (unsafe { &mut *stage }) else { unreachable!("a running task has its future") };
        // SAFETY: the future is in its allocation for good: it is only ever dropped in place, below or by `clear`.
        unsafe { Pin::new_unchecked(future) }.poll(cx)
    }));
    let output = match polled {
        Ok(Poll::Pending) => return Poll::Pending,
        Ok(Poll::Ready(output)) => Ok(output),
        Err(payload) => Err(JoinError::panicked(payload)),
    };
    // Drops the future in place. If that panics the output is stored all the same: an assignment writes its value on both paths.
    // SAFETY: as above.
    let _ = catch_unwind(AssertUnwindSafe(|| unsafe { *stage = Stage::Output(output) }));
    Poll::Ready(())
}

/// Drops the future or the output, whichever is there. A panic in its destructor is caught.
///
/// # Safety
/// As [`stage`], and the state word gives the caller the stage.
unsafe fn clear<F: Future>(ptr: NonNull<Header>) {
    // SAFETY: the caller's contract.
    let _ = catch_unwind(AssertUnwindSafe(|| unsafe { *stage::<F>(ptr) = Stage::Empty }));
}

/// Moves the output to `into`, an `Option<Result<F::Output, JoinError>>`.
///
/// # Safety
/// As [`clear`], and `into` points to a valid `Option` of that type.
unsafe fn take_output<F: Future>(ptr: NonNull<Header>, into: *mut ()) {
    // SAFETY: the caller's contract.
    let taken = unsafe { std::ptr::replace(stage::<F>(ptr), Stage::Empty) };
    if let Stage::Output(output) = taken {
        // SAFETY: the caller's contract.
        unsafe { *into.cast::<Option<Result<F::Output, JoinError>>>() = Some(output) };
    } else {
        unreachable!("a completed task has its output")
    }
}

/// Frees the task.
///
/// # Safety
/// As [`stage`], and nothing refers to the task any more.
unsafe fn dealloc<F: Future>(ptr: NonNull<Header>) {
    // SAFETY: the pointer came from `Box::into_raw` of this type, and this is the last use of it.
    let cell = unsafe { Box::from_raw(ptr.cast::<Cell<F>>().as_ptr()) };
    // By now the stage is empty: the future or the output went when the task was closed.
    let _ = catch_unwind(AssertUnwindSafe(|| drop(cell)));
}

/// Creates a scheduled task and its two handles.
///
/// # Safety
/// The runnable, the wakers and the join handle may go to any thread: `future` must bear being polled and dropped wherever the
/// schedule takes it, or guard itself against it.
pub(crate) unsafe fn allocate<F>(id: u64, future: F, schedule: Arc<dyn Schedule>) -> (Task, JoinHandle<F::Output>)
where
    F: Future + 'static,
    F::Output: 'static,
{
    let header = Header::scheduled(id, schedule, Cell::<F>::VTABLE);
    let ptr = into_ptr(Cell { header, stage: UnsafeCell::new(Stage::Future(future)) });
    // SAFETY: the state word counts one runnable and one join handle, made here once each.
    unsafe { (Runnable::from_ptr(ptr), JoinHandle::from_ptr(ptr)) }
}

pub(crate) fn refused<T: 'static>(id: u64) -> JoinHandle<T> {
    struct Nowhere;
    impl Schedule for Nowhere {
        fn schedule(&self, _: Task) {}
    }
    let header = Header::closed(id, Arc::new(Nowhere), Cell::<Pending<T>>::VTABLE);
    let ptr = into_ptr(Cell::<Pending<T>> { header, stage: UnsafeCell::new(Stage::Empty) });
    // SAFETY: the state word counts one join handle, made here.
    unsafe { JoinHandle::from_ptr(ptr) }
}

fn into_ptr<F: Future>(cell: Cell<F>) -> NonNull<Header> {
    NonNull::from(Box::leak(Box::new(cell))).cast()
}
