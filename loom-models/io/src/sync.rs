//! What `gatotkaca-snap-core/src/sync.rs` names, with loom's types, and with what loom lacks.

use std::sync::LockResult;
use std::time::Duration;

pub(crate) use loom::sync::MutexGuard;
pub(crate) use std::sync::atomic::Ordering;
pub(crate) use std::sync::{PoisonError, TryLockError};

use loom::sync::atomic::fence;

/// Loom's, with a `try_lock` that does not wait. Loom takes a thread that is about to try a lock for one that waits for it: while another
/// thread has the lock, it does not run, though the real one goes on at once without it. Whoever polls the reactor keeps the turn for as long
/// as it waits, so the thread that was to wake it never came to. Here the tries of one lock come one after the other, so none is under
/// way while another takes the lock.
#[derive(Debug, Default)]
pub(crate) struct Mutex<T> {
    value: loom::sync::Mutex<T>,
    tries: loom::sync::Mutex<()>,
}

impl<T> Mutex<T> {
    pub(crate) fn new(value: T) -> Self {
        Self { value: loom::sync::Mutex::new(value), tries: loom::sync::Mutex::new(()) }
    }

    pub(crate) fn lock(&self) -> LockResult<MutexGuard<'_, T>> {
        self.value.lock()
    }

    pub(crate) fn try_lock(&self) -> std::sync::TryLockResult<MutexGuard<'_, T>> {
        let _one_at_a_time = self.tries.lock().unwrap_or_else(PoisonError::into_inner);
        self.value.try_lock()
    }
}

/// `park` and `unpark` of the models' own, on a lock and a condition of loom. Loom's `unpark` makes the thread runnable whatever it waits
/// for, also a lock or a `join`, which fails the model or lets two threads into one lock; and it forgets an `unpark` that came early when the
/// thread blocks on something else before it parks. std does neither: its token waits for the next `park`, and so does this one.
pub(crate) mod thread {
    use std::sync::Arc;

    use loom::sync::{Condvar, Mutex};

    #[derive(Debug, Default)]
    struct Token {
        there: Mutex<bool>,
        changed: Condvar,
    }

    #[derive(Debug, Clone)]
    pub(crate) struct Thread(Arc<Token>);

    loom::thread_local! {
        static TOKEN: Thread = Thread(Arc::default());
    }

    pub(crate) fn current() -> Thread {
        TOKEN.with(Clone::clone)
    }

    impl Thread {
        pub(crate) fn unpark(&self) {
            *self.0.there.lock().unwrap() = true;
            self.0.changed.notify_one();
        }
    }

    pub(crate) fn park() {
        let thread = current();
        let mut there = thread.0.there.lock().unwrap();
        while !*there {
            there = thread.0.changed.wait(there).unwrap();
        }
        *there = false;
    }

    /// Loom has no time: a wait with a limit is one without.
    pub(crate) fn park_timeout(_: std::time::Duration) {
        park();
    }

    pub(crate) fn sleep(_: std::time::Duration) {
        loom::thread::yield_now();
    }
}

/// A clock that stands still, so that every run of a model takes the same way.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub struct Instant;

impl Instant {
    pub fn now() -> Self {
        Self
    }

    pub fn elapsed(self) -> Duration {
        Duration::ZERO
    }

    pub fn saturating_duration_since(self, _: Self) -> Duration {
        Duration::ZERO
    }
}

/// Loom takes a `SeqCst` load or store for an `AcqRel` one, which allows orders that the real one forbids: "I write mine, then read yours"
/// on two threads may then both read the old value, and the reactor rests on that they cannot. A `fence(SeqCst)` it models rightly, so
/// these put one after each such store and before each such load. The other operations read the last value anyway.
macro_rules! atomic {
    ($name:ident, $value:ty) => {
        #[derive(Debug)]
        pub(crate) struct $name(loom::sync::atomic::$name);

        impl $name {
            pub(crate) fn new(value: $value) -> Self {
                Self(loom::sync::atomic::$name::new(value))
            }

            pub(crate) fn load(&self, order: Ordering) -> $value {
                if order == Ordering::SeqCst {
                    fence(Ordering::SeqCst);
                }
                self.0.load(order)
            }

            pub(crate) fn store(&self, value: $value, order: Ordering) {
                self.0.store(value, order);
                if order == Ordering::SeqCst {
                    fence(Ordering::SeqCst);
                }
            }

            pub(crate) fn swap(&self, value: $value, order: Ordering) -> $value {
                self.0.swap(value, order)
            }
        }
    };
}

atomic!(AtomicBool, bool);
atomic!(AtomicUsize, usize);

impl AtomicUsize {
    pub(crate) fn fetch_add(&self, value: usize, order: Ordering) -> usize {
        self.0.fetch_add(value, order)
    }

    pub(crate) fn fetch_sub(&self, value: usize, order: Ordering) -> usize {
        self.0.fetch_sub(value, order)
    }
}

/// Loom's, with the one call of std that it lacks.
#[derive(Debug, Default)]
pub(crate) struct Condvar(loom::sync::Condvar);

impl Condvar {
    pub(crate) fn notify_one(&self) {
        self.0.notify_one();
    }

    /// Without the limit: loom has no time.
    pub(crate) fn wait_timeout_while<'a, T>(
        &self,
        mut guard: MutexGuard<'a, T>,
        _: Duration,
        mut condition: impl FnMut(&mut T) -> bool,
    ) -> LockResult<(MutexGuard<'a, T>, ())> {
        while condition(&mut guard) {
            guard = self.0.wait(guard).unwrap_or_else(PoisonError::into_inner);
        }
        Ok((guard, ()))
    }
}

/// Loom's, which does not take the `const { }` of std's.
macro_rules! thread_local_of_loom {
    ($(#[$attr:meta])* static $name:ident: $t:ty = const { $init:expr };) => {
        loom::thread_local! { $(#[$attr])* static $name: $t = $init; }
    };
}
pub(crate) use thread_local_of_loom as thread_local;
