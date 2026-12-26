//! Waits for I/O events and timers, and wakes the tasks that wait for them. Adapted from async-io's `reactor.rs`.

use std::collections::BTreeMap;
use std::io;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, TryLockError};
use std::task::Waker;
use std::time::{Duration, Instant};

use polling::{Event, Events, Poller};

use crate::driver::Helper;
use crate::lock;
use crate::signals::{SIGNAL_KEY, SignalHub};
use crate::slab::Slab;
use crate::source::Source;

/// The reactor has been stopped: it will wake nobody any more.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Stopped;

impl From<Stopped> for io::Error {
    fn from(_: Stopped) -> Self {
        Self::other("the runtime is shut down")
    }
}

/// One poller and what waits for it. Whoever has the [`Turn`] polls (`driver.rs`); everything else works from any thread.
#[derive(Debug)]
pub struct Reactor {
    pub(crate) poller: Poller,
    /// The number of the current round of polling, raised before each wait. A waiter only believes events of a round that began after it
    /// started to wait: those of an earlier one may be stale.
    ticker: AtomicUsize,
    /// What the poller reports. Who holds the lock is the one that polls.
    events: Mutex<Events>,
    /// A thread waits for events, or is about to: it has to be told of an earlier timer.
    waits: AtomicBool,
    /// How many [`Parker`](crate::Parker)s there are.
    pub(crate) parkers: AtomicUsize,
    /// For the thread in [`run`](Self::run).
    pub(crate) helper: Helper,
    sources: Mutex<Slab<Arc<Source>>>,
    /// The timers, in the order they fire. The number tells apart those of the same instant.
    timers: Mutex<Timers>,
    pub(crate) signals: SignalHub,
    /// Set when the runtime begins to shut down: the interface's `register` fails from then on.
    refuses: AtomicBool,
    stopped: AtomicBool,
}

#[derive(Debug, Default)]
struct Timers {
    next: u64,
    waiting: BTreeMap<(Instant, u64), Waker>,
}

impl Reactor {
    /// A reactor that nobody runs yet.
    ///
    /// # Errors
    ///
    /// The system's error if it gives no poller.
    pub fn new() -> io::Result<Arc<Self>> {
        Ok(Arc::new(Self {
            poller: Poller::new()?,
            ticker: AtomicUsize::new(0),
            events: Mutex::new(Events::new()),
            waits: AtomicBool::new(false),
            parkers: AtomicUsize::new(0),
            helper: Helper::default(),
            sources: Mutex::new(Slab::new()),
            timers: Mutex::default(),
            signals: SignalHub::default(),
            refuses: AtomicBool::new(false),
            stopped: AtomicBool::new(false),
        }))
    }

    /// Ends [`run`](Self::run). Whoever waits for a source is woken and gets an error; a timer is woken and finds the reactor stopped.
    pub fn stop(&self) {
        self.stopped.store(true, Ordering::SeqCst);
        self.notify();
        self.helper.call();
    }

    /// Ends the wait of the thread that polls, or the next one.
    pub(crate) fn notify(&self) {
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
        wakers.extend(std::mem::take(&mut lock(&self.timers).waiting).into_values());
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
        source.remove(&self.poller);
        drop(sources);
        drop(removed);
    }

    // ===== timers =====

    /// Wakes `waker` at `when`, once. The number takes the timer out again.
    ///
    /// # Errors
    ///
    /// If the reactor has been stopped.
    pub fn insert_timer(&self, when: Instant, waker: &Waker) -> Result<u64, Stopped> {
        let mut timers = lock(&self.timers);
        // Under the lock: `run` clears the timers after it saw the flag.
        if self.is_stopped() {
            return Err(Stopped);
        }
        timers.next += 1;
        let id = timers.next;
        timers.waiting.insert((when, id), waker.clone());
        let is_first = timers.waiting.first_key_value().is_some_and(|(key, _)| *key == (when, id));
        drop(timers);
        // Whoever waits does so until the first timer. Who begins after this sees the new one.
        if is_first && self.waits.load(Ordering::SeqCst) {
            self.notify();
        }
        Ok(id)
    }

    /// Takes a timer out. One that has fired is gone already.
    pub fn remove_timer(&self, when: Instant, id: u64) {
        let waker = lock(&self.timers).waiting.remove(&(when, id));
        drop(waker);
    }

    /// Collects the wakers of the timers that are due. Returns how long to wait for the next one, zero if some were due.
    fn process_timers(&self, wakers: &mut Vec<Waker>) -> Option<Duration> {
        let mut timers = lock(&self.timers);
        let now = Instant::now();
        // Just after `now`, so that a timer set for exactly `now` is due.
        let later = timers.waiting.split_off(&(now + Duration::from_nanos(1), 0));
        let due = std::mem::replace(&mut timers.waiting, later);
        if due.is_empty() {
            return timers.waiting.keys().next().map(|(when, _)| when.saturating_duration_since(now));
        }
        drop(timers);
        wakers.extend(due.into_values());
        Some(Duration::ZERO)
    }

    // ===== polling =====

    /// Waits for the turn to poll.
    pub(crate) fn lock(&self) -> Turn<'_> {
        Turn { reactor: self, events: lock(&self.events) }
    }

    /// The turn to poll, if no other thread has it.
    pub(crate) fn try_lock(&self) -> Option<Turn<'_>> {
        let events = match self.events.try_lock() {
            Ok(events) => events,
            Err(TryLockError::Poisoned(poisoned)) => poisoned.into_inner(),
            Err(TryLockError::WouldBlock) => return None,
        };
        Some(Turn { reactor: self, events })
    }

    fn dispatch(&self, events: &Events, tick: usize, wakers: &mut Vec<Waker>) -> io::Result<()> {
        let mut result = Ok(());
        let sources = lock(&self.sources);
        for event in events.iter() {
            if event.key == SIGNAL_KEY {
                self.signals.receive(&self.poller, wakers);
                continue;
            }
            // Its source may be gone, or the key belong to a new one: then this is a wake-up for nothing, and the operation is tried again.
            let Some(source) = sources.get(event.key) else { continue };
            // smol returns at the first error here, and forgets whom it was about to wake (`PARITY.md`, N14).
            if let Err(error) = source.deliver(&self.poller, tick, event, wakers) {
                result = Err(error);
            }
        }
        result
    }
}

/// The right to poll. One thread at a time has it.
pub(crate) struct Turn<'a> {
    reactor: &'a Reactor,
    events: MutexGuard<'a, Events>,
}

impl Turn<'_> {
    /// One round: fires timers, waits for events, at most for `limit`, and wakes who waits for them.
    pub(crate) fn react(&mut self, limit: Option<Duration>) -> io::Result<()> {
        let reactor = self.reactor;
        let mut wakers = Vec::new();
        // Before the look at the timers.
        reactor.waits.store(true, Ordering::SeqCst);
        let next = reactor.process_timers(&mut wakers);
        let timeout = match (next, limit) {
            (Some(next), Some(limit)) => Some(next.min(limit)),
            (next, limit) => next.or(limit),
        };
        let tick = reactor.ticker.fetch_add(1, Ordering::SeqCst).wrapping_add(1);
        self.events.clear();
        let waited = reactor.poller.wait(&mut self.events, timeout);
        reactor.waits.store(false, Ordering::SeqCst);
        let result = match waited {
            Ok(0) => {
                if timeout != Some(Duration::ZERO) {
                    reactor.process_timers(&mut wakers);
                }
                Ok(())
            }
            Ok(_) => reactor.dispatch(&self.events, tick, &mut wakers),
            Err(error) if error.kind() == io::ErrorKind::Interrupted => Ok(()),
            Err(error) => Err(error),
        };
        wake_all(wakers);
        result
    }
}

/// Wakes them all. One that panics does not stop the others, or the thread.
fn wake_all(wakers: Vec<Waker>) {
    for waker in wakers {
        let _ = catch_unwind(AssertUnwindSafe(|| waker.wake()));
    }
}

/// An event that asks for the directions somebody waits for.
pub(crate) fn interest(key: usize, readable: bool, writable: bool) -> Event {
    Event::new(key, readable, writable)
}
