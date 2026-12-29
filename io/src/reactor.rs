//! Waits for I/O events, and wakes the tasks that wait for them. Adapted from async-io's `reactor.rs`.

use std::io;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, TryLockError};
use std::task::Waker;
use std::time::Duration;

use adaptif_gatotkaca_snap_contracts::error::SnapError;
use gk_snap_timer::TimerHandle;

use crate::driver::Helper;
use crate::lock;
use crate::poller::{Poller, SIGNAL_KEY, Waiter};
use crate::signals::SignalHub;
use crate::slab::Slab;
use crate::source::Source;

/// The reactor has been stopped: it will wake nobody any more.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Stopped;

impl From<Stopped> for io::Error {
    fn from(_: Stopped) -> Self {
        SnapError::ShutDown.into()
    }
}

/// One poller and what waits for it. Whoever has the `Turn` polls (`driver.rs`); everything else works from any thread.
#[derive(Debug)]
pub struct Reactor {
    pub(crate) poller: Poller,
    /// The number of the current round of polling, raised before each wait. A waiter only believes events of a round that began after it
    /// started to wait: those of an earlier one may be stale.
    ticker: AtomicUsize,
    /// Waits, and holds what the poller reports. Who holds the lock is the one that polls.
    waiter: Mutex<Waiter>,
    /// How many [`Parker`](crate::Parker)s there are.
    pub(crate) parkers: AtomicUsize,
    /// For the thread in [`run`](Self::run).
    pub(crate) helper: Helper,
    sources: Mutex<Slab<Arc<Source>>>,
    pub(crate) signals: SignalHub,
    /// For the limits of time of the sockets here, wherever they are polled.
    timers: Option<TimerHandle>,
    /// Set when the runtime begins to shut down: the interface's `register` fails from then on.
    refuses: AtomicBool,
    stopped: AtomicBool,
}

impl Reactor {
    /// A reactor that nobody runs yet.
    ///
    /// # Errors
    ///
    /// The system's error if it gives no poller.
    pub fn new() -> io::Result<Arc<Self>> {
        Self::make(None)
    }

    /// As [`new`](Self::new), with timers for whoever limits the time that a socket waits.
    ///
    /// # Errors
    ///
    /// As [`new`](Self::new).
    pub fn with_timers(timers: TimerHandle) -> io::Result<Arc<Self>> {
        Self::make(Some(timers))
    }

    fn make(timers: Option<TimerHandle>) -> io::Result<Arc<Self>> {
        let (poller, waiter) = Poller::new()?;
        Ok(Arc::new(Self {
            poller,
            ticker: AtomicUsize::new(0),
            waiter: Mutex::new(waiter),
            parkers: AtomicUsize::new(0),
            helper: Helper::default(),
            sources: Mutex::new(Slab::new()),
            signals: SignalHub::default(),
            timers,
            refuses: AtomicBool::new(false),
            stopped: AtomicBool::new(false),
        }))
    }

    /// Its timers, if it was given any.
    pub fn timers(&self) -> Option<&TimerHandle> {
        self.timers.as_ref()
    }

    /// Ends [`run`](Self::run). Whoever waits for a source is woken and gets an error.
    pub fn stop(&self) {
        self.stopped.store(true, Ordering::SeqCst);
        self.notify();
        self.helper.call();
    }

    /// Ends the wait of the thread that polls, or the next one.
    pub(crate) fn notify(&self) {
        // It fails only if the system is out of resources; that thread then hears of it after its present wait.
        let _ = self.poller.notify();
    }

    /// Whether [`stop`](Self::stop) was called.
    pub fn is_stopped(&self) -> bool {
        self.stopped.load(Ordering::SeqCst)
    }

    /// Makes the interface's `register` fail from now on. Everything else goes on.
    pub fn refuse_registrations(&self) {
        self.refuses.store(true, Ordering::SeqCst);
    }

    pub(crate) fn refuses_registrations(&self) -> bool {
        self.refuses.load(Ordering::SeqCst)
    }

    pub(crate) fn release_waiters(&self) {
        let mut wakers = Vec::new();
        for source in lock(&self.sources).iter() {
            source.drain_into(&mut wakers);
        }
        self.signals.drain_into(&mut wakers);
        wake_all(wakers);
    }

    pub(crate) fn ticker(&self) -> usize {
        self.ticker.load(Ordering::SeqCst)
    }

    // ===== sources =====

    /// Adds a source, with no interest in it yet.
    ///
    /// # Errors
    ///
    /// The poller's error if it refuses the source.
    pub(crate) fn insert_io(&self, make: impl FnOnce(usize) -> Source) -> io::Result<Arc<Source>> {
        if self.is_stopped() {
            return Err(Stopped.into());
        }
        let source = {
            let mut sources = lock(&self.sources);
            let mut inserted = None;
            sources.insert_with(|key| inserted.insert(Arc::new(make(key))).clone());
            inserted
        };
        let Some(source) = source else { unreachable!("made just above") };
        if let Err(error) = source.add(&self.poller) {
            lock(&self.sources).remove(source.key);
            return Err(error);
        }
        Ok(source)
    }

    /// Takes a source out. Afterwards nothing here uses its descriptor any more.
    pub(crate) fn remove_io(&self, source: &Source) {
        // Under this lock, so that `react` is not just re-arming it.
        let mut sources = lock(&self.sources);
        let removed = sources.remove(source.key);
        let mut wakers = Vec::new();
        source.remove(&self.poller, &mut wakers);
        drop(sources);
        drop(removed);
        // After the lock: a waker may drop a task on the spot, and with it another socket, which comes here too (`docs/GOTCHAS.md`).
        wake_all(wakers);
    }

    // ===== polling =====

    /// Waits for the turn to poll.
    pub(crate) fn lock(&self) -> Turn<'_> {
        Turn { reactor: self, waiter: lock(&self.waiter) }
    }

    /// The turn to poll, if no other thread has it.
    pub(crate) fn try_lock(&self) -> Option<Turn<'_>> {
        let waiter = match self.waiter.try_lock() {
            Ok(waiter) => waiter,
            Err(TryLockError::Poisoned(poisoned)) => poisoned.into_inner(),
            Err(TryLockError::WouldBlock) => return None,
        };
        Some(Turn { reactor: self, waiter })
    }

    fn dispatch(&self, waiter: &Waiter, tick: usize, wakers: &mut Vec<Waker>) -> io::Result<()> {
        let mut result = Ok(());
        let sources = lock(&self.sources);
        for (key, ready) in waiter.events() {
            if key == SIGNAL_KEY {
                self.signals.receive(wakers);
                continue;
            }
            // Its source may be gone, or the key belong to a new one: then this is a wake-up for nothing, and the operation is tried again.
            let Some(source) = sources.get(key) else { continue };
            // smol returns at the first error here, and forgets whom it was about to wake (`PARITY.md`, N14).
            if let Err(error) = source.deliver(&self.poller, tick, ready, wakers) {
                result = Err(error);
            }
        }
        result
    }
}

/// The right to poll. One thread at a time has it.
pub(crate) struct Turn<'a> {
    reactor: &'a Reactor,
    waiter: MutexGuard<'a, Waiter>,
}

impl Turn<'_> {
    /// One round: waits for events, at most for `limit`, and wakes who waits for them.
    pub(crate) fn react(&mut self, limit: Option<Duration>) -> io::Result<()> {
        let reactor = self.reactor;
        let mut wakers = Vec::new();
        let tick = reactor.ticker.fetch_add(1, Ordering::SeqCst).wrapping_add(1);
        let result = match self.waiter.wait(limit) {
            Ok(false) => Ok(()),
            Ok(true) => reactor.dispatch(&self.waiter, tick, &mut wakers),
            Err(error) if error.kind() == io::ErrorKind::Interrupted => Ok(()),
            Err(error) => Err(error),
        };
        wake_all(wakers);
        result
    }
}

/// Wakes them all. One that panics does not stop the others, or the thread; the panic hook has told of it.
pub(crate) fn wake_all(wakers: Vec<Waker>) {
    for waker in wakers {
        let _ = catch_unwind(AssertUnwindSafe(|| waker.wake()));
    }
}
