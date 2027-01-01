//! What `src/primitives.rs` names, with loom's types, and with what loom lacks.

use std::cell::Cell;

pub(crate) use gatotkaca_snap_core::Instant;
pub(crate) use loom::sync::atomic::fence;
pub(crate) use loom::sync::{Condvar, Mutex, MutexGuard};
pub(crate) use std::sync::PoisonError;
pub(crate) use std::sync::atomic::Ordering;

/// With an order: loom asks that a model takes the same way each time, and the order of std's `HashMap` is another one in each map.
pub(crate) type HashMap<K, V> = std::collections::BTreeMap<K, V>;

pub(crate) mod thread {
    pub(crate) use loom::thread::{ThreadId, current};
}

/// As in `loom-models/io/src/sync.rs`: loom takes a `SeqCst` load or store for an `AcqRel` one, which allows orders that the real one
/// forbids. The queues rest on "I write mine, then read yours" (`src/queues.rs`, "Waking"), with a fence of their own where two words are
/// involved; these put one after each such store and before each such load, so that the lengths of the queues count as well.
macro_rules! atomic {
    ($name:ident, $value:ty) => {
        #[derive(Debug, Default)]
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

/// A thread-local of loom, with the calls of std's that loom's lacks.
pub(crate) struct Key<T: 'static>(pub(crate) &'static loom::thread::LocalKey<T>);

impl<T: 'static> Key<T> {
    pub(crate) fn with<R>(&'static self, f: impl FnOnce(&T) -> R) -> R {
        self.0.with(f)
    }

    pub(crate) fn try_with<R>(&'static self, f: impl FnOnce(&T) -> R) -> Result<R, loom::thread::AccessError> {
        self.0.try_with(f)
    }
}

impl<T: Copy + 'static> Key<Cell<T>> {
    pub(crate) fn get(&'static self) -> T {
        self.0.with(Cell::get)
    }

    pub(crate) fn set(&'static self, value: T) {
        self.0.with(|cell| cell.set(value));
    }

    pub(crate) fn replace(&'static self, value: T) -> T {
        self.0.with(|cell| cell.replace(value))
    }
}

/// Loom's, which does not take the `const { }` of std's: each thread of a model has a value of its own, though they are one thread of the
/// system.
macro_rules! thread_local_of_loom {
    () => {};
    ($(#[$attr:meta])* static $name:ident: $t:ty = const { $init:expr }; $($rest:tt)*) => {
        $(#[$attr])*
        static $name: $crate::primitives::Key<$t> = {
            loom::thread_local! { static INNER: $t = $init; }
            $crate::primitives::Key(&INNER)
        };
        $crate::primitives::thread_local! { $($rest)* }
    };
}
pub(crate) use thread_local_of_loom as thread_local;
