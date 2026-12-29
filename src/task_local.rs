//! Values that belong to a task.

use std::cell::RefCell;
use std::fmt;
use std::future::Future;
use std::pin::Pin;
use std::task::{Context, Poll};
use std::thread;

use adaptif_gatotkaca_runtime::task_local::GatotkacaTaskLocal;

/// A key to a value of one task. Declared with [`task_local!`](crate::task_local).
pub struct LocalKey<T: 'static> {
    slot: thread::LocalKey<RefCell<Option<T>>>,
}

/// Declares task-local keys: `task_local! { pub static ID: u32; static NAME: String; }`.
#[macro_export]
macro_rules! task_local {
    ($($(#[$attribute:meta])* $vis:vis static $name:ident: $value:ty);* $(;)?) => {$(
        $(#[$attribute])*
        $vis static $name: $crate::LocalKey<$value> = {
            ::std::thread_local! {
                static SLOT: ::std::cell::RefCell<::std::option::Option<$value>> = const { ::std::cell::RefCell::new(::std::option::Option::None) };
            }
            $crate::LocalKey::__new(SLOT)
        };
    )*};
}

impl<T: 'static> LocalKey<T> {
    /// For [`task_local!`](crate::task_local) alone.
    #[doc(hidden)]
    pub const fn __new(slot: thread::LocalKey<RefCell<Option<T>>>) -> Self {
        Self { slot }
    }

    /// Exchanges the thread's value with `value`.
    fn swap(&'static self, value: &mut Option<T>) {
        self.slot.with(|slot| std::mem::swap(&mut *slot.borrow_mut(), value));
    }

    /// Runs `work` with the value in the thread's slot, and takes it back afterwards, also after a panic.
    fn with_swapped<R>(&'static self, value: &mut Option<T>, work: impl FnOnce() -> R) -> R {
        struct Back<'a, T: 'static>(&'static LocalKey<T>, &'a mut Option<T>);
        impl<T: 'static> Drop for Back<'_, T> {
            fn drop(&mut self) {
                self.0.swap(self.1);
            }
        }
        self.swap(value);
        let _back = Back(self, value);
        work()
    }
}

impl<T: 'static> fmt::Debug for LocalKey<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("LocalKey { .. }")
    }
}

impl<T: 'static> GatotkacaTaskLocal for LocalKey<T> {
    type Value = T;
    type Scope<F: Future> = Scope<T, F>;

    fn scope<F: Future>(&'static self, value: T, future: F) -> Scope<T, F> {
        Scope { key: self, value: Some(value), future: Some(Box::pin(future)) }
    }

    fn sync_scope<F, R>(&'static self, value: T, work: F) -> R
    where
        F: FnOnce() -> R,
    {
        self.with_swapped(&mut Some(value), work)
    }

    fn with<F, R>(&'static self, f: F) -> R
    where
        F: FnOnce(&T) -> R,
    {
        match self.try_with(f) {
            Some(output) => output,
            None => panic!("cannot access a task-local value outside of its scope"),
        }
    }

    fn try_with<F, R>(&'static self, f: F) -> Option<R>
    where
        F: FnOnce(&T) -> R,
    {
        self.slot.try_with(|slot| slot.borrow().as_ref().map(f)).ok().flatten()
    }
}

/// A future that sees a task-local value. From [`GatotkacaTaskLocal::scope`].
///
/// The future is boxed: pinning it in place would need unsafe code.
#[must_use = "futures do nothing unless polled"]
pub struct Scope<T: 'static, F> {
    key: &'static LocalKey<T>,
    value: Option<T>,
    /// `None` once it is done: it is dropped inside the scope.
    future: Option<Pin<Box<F>>>,
}

// Nothing of it is pinned: the future is in its box.
impl<T, F> Unpin for Scope<T, F> {}

impl<T: 'static, F: Future> Future for Scope<T, F> {
    type Output = F::Output;

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<F::Output> {
        let this = &mut *self;
        let Some(future) = &mut this.future else { panic!("`Scope` polled after completion") };
        let polled = this.key.with_swapped(&mut this.value, || future.as_mut().poll(cx));
        if polled.is_ready() {
            let done = &mut this.future;
            this.key.with_swapped(&mut this.value, || *done = None);
        }
        polled
    }
}

impl<T: 'static, F> Drop for Scope<T, F> {
    fn drop(&mut self) {
        // Else the future goes with its field, without the value, as in tokio: in the destructor of another thread-local, where the slot may be
        // gone, and while somebody looks at the value.
        if self.future.is_some() && self.key.slot.try_with(|slot| slot.try_borrow_mut().is_ok()).unwrap_or(false) {
            let future = &mut self.future;
            self.key.with_swapped(&mut self.value, || *future = None);
        }
    }
}

impl<T: 'static, F> fmt::Debug for Scope<T, F> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Scope").finish_non_exhaustive()
    }
}
