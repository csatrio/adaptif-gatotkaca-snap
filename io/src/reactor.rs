//! One poller and what waits for it: sources, timers and signals. Adapted from async-io's `reactor.rs`.
//!
//! A reactor belongs to one thread, which sleeps in it ([`Reactors::sleep`](crate::Reactors::sleep)): what its poller reports is seen, and
//! woken, on that thread. Everything else works from any thread.
//!
//! # Sleeping and waking
//!
//! [`Reactor::sleeper`] says where that thread is: [`AWAKE`], [`POLLING`] (in the poller, or about to be), or [`NOTIFIED`] (told to leave
//! it). The thread goes from `AWAKE` to `POLLING` before it looks at its timers and waits; [`Reactor::wake`] swaps in `NOTIFIED`, and
//! notifies the poller only if it found `POLLING`. So a wake of a thread that is awake is one swap, and one that comes before the wait keeps
//! the wait from happening: the step to `POLLING` fails. Whoever wakes makes its reason visible first; the thread looks at its reasons again
//! after every return.

use std::collections::BTreeMap;
use std::io;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::sync::atomic::{AtomicBool, AtomicU8, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, TryLockError};
use std::task::Waker;
use std::thread;
use std::time::{Duration, Instant};

use polling::{Event, Events, Poller};

use crate::lock;
use crate::signals::{SIGNAL_KEY, SignalHub};
use crate::slab::Slab;
use crate::source::Source;
use crate::sys::Peek;
use crate::watch::{KernelTimer, Watched};

/// The keys of the dead man's switches that a poller holds for the reactors its thread watches (`watch`): this one for reactor 0, the
/// one below it for reactor 1, and so on.
pub(crate) const SWITCH_KEY: usize = usize::MAX - 3;
/// The last of them: far more than a runtime has workers.
const LAST_SWITCH_KEY: usize = SWITCH_KEY - (1 << 20);

/// The key of the kernel's timer of a reactor (`watch`): it stands for the first timer while the reactor is watched. Sources count up from zero; `usize::MAX` is the poller's own,
/// and the one below it the signals'.
pub(crate) const TIMER_KEY: usize = usize::MAX - 2;

/// The thread of the reactor runs.
const AWAKE: u8 = 0;
/// It waits in the poller, or is on its way there: it has not looked at the timers yet.
const POLLING: u8 = 1;
/// It was woken, and has not seen it.
const NOTIFIED: u8 = 2;

/// The reactor has been stopped: it will wake nobody any more.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Stopped;

impl From<Stopped> for io::Error {
    fn from(_: Stopped) -> Self {
        Self::other("the runtime is shut down")
    }
}

/// What the reactors of one runtime have in common.
#[derive(Debug, Default)]
pub(crate) struct Shared {
    /// Set when the runtime begins to shut down: the interface's `register` fails from then on.
    pub(crate) refuses: AtomicBool,
    pub(crate) stopped: AtomicBool,
}

/// One poller and what waits for it.
#[derive(Debug)]
pub(crate) struct Reactor {
    /// Which one of its [`Reactors`](crate::Reactors).
    pub(crate) index: usize,
    pub(crate) poller: Arc<Poller>,
    /// Says whether the poller has events, where asking the poller itself is slow. Declared after it: it watches it.
    peek: Peek,
    /// The number of the current round of polling, raised before each wait. A waiter only believes events of a round that began after it
    /// started to wait: those of an earlier one may be stale.
    ticker: AtomicUsize,
    /// What the poller reports. Who holds the lock has the turn to poll: the reactor's thread, or the one that watches it while that is busy.
    round: Mutex<Round>,
    /// Where the reactor's thread is (module docs).
    sleeper: AtomicU8,
    /// How often that thread came back from a wait.
    wake_ups: AtomicUsize,
    sources: Mutex<Slab<Arc<Source>>>,
    /// The timers, in the order they fire. The number tells apart those of the same instant.
    timers: Mutex<Timers>,
    pub(crate) signals: SignalHub,
    /// Who looks at this reactor while its thread is busy.
    pub(crate) watched: Watched,
    shared: Arc<Shared>,
}

#[derive(Debug)]
struct Round {
    events: Events,
    /// The sources of the events, taken from the table before any of them is locked.
    ready: Vec<(Arc<Source>, Event)>,
    /// The reactors whose switches ran out, for the watch to take.
    switches: Vec<usize>,
}

#[derive(Debug, Default)]
struct Timers {
    next: u64,
    waiting: BTreeMap<(Instant, u64), Waker>,
    /// Set to the first timer while the reactor's thread is busy.
    kernel: KernelTimer,
}

impl Timers {
    fn first(&self) -> Option<Instant> {
        self.waiting.keys().next().map(|(when, _)| *when)
    }
}

impl Reactor {
    pub(crate) fn new(index: usize, poller: Arc<Poller>, watched: Watched, shared: Arc<Shared>) -> io::Result<Self> {
        Ok(Self {
            index,
            peek: Peek::new(&poller)?,
            poller,
            ticker: AtomicUsize::new(0),
            round: Mutex::new(Round { events: Events::new(), ready: Vec::new(), switches: Vec::new() }),
            sleeper: AtomicU8::new(AWAKE),
            wake_ups: AtomicUsize::new(0),
            sources: Mutex::new(Slab::new()),
            timers: Mutex::default(),
            signals: SignalHub::default(),
            watched,
            shared,
        })
    }

    pub(crate) fn is_stopped(&self) -> bool {
        self.shared.stopped.load(Ordering::SeqCst)
    }

    /// Wakes whoever waits here, for good: called once the reactors are stopped.
    pub(crate) fn release_waiters(&self) {
        let mut wakers = Vec::new();
        // A source is locked without the table (`dispatch`).
        let sources: Vec<Arc<Source>> = lock(&self.sources).iter().cloned().collect();
        for source in sources {
            source.drain_into(&mut wakers);
        }
        wakers.extend(std::mem::take(&mut lock(&self.timers).waiting).into_values());
        self.signals.drain_into(&mut wakers);
        wake_all(wakers);
    }

    pub(crate) fn ticker(&self) -> usize {
        self.ticker.load(Ordering::SeqCst)
    }

    pub(crate) fn wake_ups(&self) -> usize {
        self.wake_ups.load(Ordering::Relaxed)
    }

    // ===== the thread of the reactor =====

    /// Ends the wait of the reactor's thread, or keeps its next one from happening.
    pub(crate) fn wake(&self) {
        if self.sleeper.swap(NOTIFIED, Ordering::SeqCst) == POLLING {
            self.watched.notify(&self.poller);
        }
    }

    /// Whether the reactor's thread waits in the poller, or is on its way there.
    #[allow(dead_code, reason = "only for the sentry (`watch/sentry.rs`)")]
    pub(crate) fn is_polling(&self) -> bool {
        self.sleeper.load(Ordering::SeqCst) == POLLING
    }

    /// The reactor's thread is about to wait. `false` if it was woken since it last waited: it does not wait then.
    pub(crate) fn begin_sleep(&self) -> bool {
        self.sleeper.compare_exchange(AWAKE, POLLING, Ordering::SeqCst, Ordering::SeqCst).is_ok()
    }

    /// The reactor's thread is back from the system's wait, and about to wake what it found: a waker that wakes this same thread then
    /// costs no system call. A wake from another thread stays in the word.
    pub(crate) fn left_poller(&self) {
        let _ = self.sleeper.compare_exchange(POLLING, AWAKE, Ordering::SeqCst, Ordering::SeqCst);
        self.wake_ups.fetch_add(1, Ordering::Relaxed);
    }

    /// The reactor's thread goes on: whatever woke it is seen by the look at its reasons that follows.
    pub(crate) fn end_sleep(&self) {
        self.sleeper.store(AWAKE, Ordering::SeqCst);
    }

    // ===== sources =====

    /// Adds a source to the table, not yet to the poller. Called with the source locked.
    pub(crate) fn insert_source(&self, source: Arc<Source>) -> usize {
        lock(&self.sources).insert_with(|_| source)
    }

    /// Takes a source out of the table. Called with the source locked.
    pub(crate) fn remove_source(&self, key: usize) {
        let removed = lock(&self.sources).remove(key);
        // Not the last one: the caller has the source.
        drop(removed);
    }

    /// How many sources are in the table.
    pub(crate) fn sources(&self) -> usize {
        lock(&self.sources).iter().count()
    }

    // ===== timers =====

    /// Wakes `waker` at `when`, once. The number takes the timer out again. `is_own`: called by the thread of this reactor.
    ///
    /// # Errors
    ///
    /// If the reactors have been stopped.
    pub(crate) fn insert_timer(&self, when: Instant, waker: &Waker, is_own: bool) -> Result<u64, Stopped> {
        let mut timers = lock(&self.timers);
        // Under the lock: `release_waiters` clears the timers after the flag was set.
        if self.is_stopped() {
            return Err(Stopped);
        }
        timers.next += 1;
        let id = timers.next;
        timers.waiting.insert((when, id), waker.clone());
        if timers.first() == Some(when) {
            // Whoever waits does so until the first timer; who begins after this sees the new one. The thread says that it is busy
            // before it looks at the timers, and that it polls before it does: one of the two is seen here, or it has not looked yet.
            if self.watched.is_busy() {
                // Its thread does not look. If the reactor is watched, whoever watches is told: by the kernel's timer, or, if the
                // busy thread sets the timer itself, as it does in every poll, by the switch that brings the watcher back. Else the
                // switch has not run out yet, and the timer is found when it does, or when the thread is back.
                if self.watched.watches_timers() {
                    if is_own {
                        drop(timers);
                        self.watched.has_a_new_timer(self);
                    } else {
                        timers.kernel.set(&self.poller, 0, TIMER_KEY, Some(when));
                    }
                }
            } else if self.sleeper.load(Ordering::SeqCst) == POLLING {
                drop(timers);
                self.wake();
            }
        }
        Ok(id)
    }

    /// Takes a timer out. One that has fired is gone already.
    pub(crate) fn remove_timer(&self, when: Instant, id: u64) {
        let mut timers = lock(&self.timers);
        let waker = timers.waiting.remove(&(when, id));
        // The kernel's timer stood for this one: it would wake a thread for nothing.
        if timers.kernel.at() == Some(when) && timers.first() != Some(when) {
            let first = timers.first();
            timers.kernel.set(&self.poller, 0, TIMER_KEY, first);
        }
        drop(timers);
        drop(waker);
    }

    /// Sets the kernel's timer to the first timer, so that the poller reports it to whoever watches while the reactor's thread is busy.
    /// After each look at a watched reactor.
    #[allow(dead_code, reason = "only where pollers are nested (`watch/nested.rs`)")]
    pub(crate) fn watch_timers(&self) {
        let mut timers = lock(&self.timers);
        let first = timers.first();
        timers.kernel.set(&self.poller, 0, TIMER_KEY, first);
    }

    /// Sets the kernel's timer to `at`, or takes it out: for what the watch needs it for beside the first timer.
    #[allow(dead_code, reason = "only where pollers are nested (`watch/nested.rs`)")]
    pub(crate) fn set_kernel_timer(&self, at: Option<Instant>) {
        lock(&self.timers).kernel.set(&self.poller, 0, TIMER_KEY, at);
    }

    /// Collects the wakers of the timers that are due. Returns how long to wait for the next one, zero if some were due.
    fn process_timers(&self, wakers: &mut Vec<Waker>) -> Option<Duration> {
        let mut timers = lock(&self.timers);
        let now = Instant::now();
        // Just after `now`, so that a timer set for exactly `now` is due.
        let later = timers.waiting.split_off(&(now + Duration::from_nanos(1), 0));
        let due = std::mem::replace(&mut timers.waiting, later);
        let first = timers.first();
        drop(timers);
        if due.is_empty() {
            return first.map(|when| when.saturating_duration_since(now));
        }
        wakers.extend(due.into_values());
        Some(Duration::ZERO)
    }

    // ===== polling =====

    /// Waits for the turn to poll.
    pub(crate) fn lock(&self) -> Turn<'_> {
        Turn { reactor: self, round: lock(&self.round) }
    }

    /// The turn to poll, if no other thread has it.
    pub(crate) fn try_lock(&self) -> Option<Turn<'_>> {
        let round = match self.round.try_lock() {
            Ok(round) => round,
            Err(TryLockError::Poisoned(poisoned)) => poisoned.into_inner(),
            Err(TryLockError::WouldBlock) => return None,
        };
        Some(Turn { reactor: self, round })
    }

    /// `Ok(true)` if the kernel's timer was among the events: a timer is due.
    fn dispatch(&self, round: &mut Round, tick: usize, wakers: &mut Vec<Waker>) -> io::Result<bool> {
        let mut result = Ok(false);
        let Round { events, ready, switches } = round;
        {
            // Only to find the sources: one that joins a reactor holds its own lock and waits for this one.
            let sources = lock(&self.sources);
            for event in events.iter() {
                match event.key {
                    SIGNAL_KEY => self.signals.receive(&self.poller, wakers),
                    TIMER_KEY => {
                        lock(&self.timers).kernel.fired();
                        result = Ok(true);
                    }
                    key if key > LAST_SWITCH_KEY => switches.push(SWITCH_KEY - key),
                    // Its source may be gone, or the key belong to a new one: then this is a wake-up for nothing, and the operation is
                    // tried again.
                    key => ready.extend(sources.get(key).map(|source| (source.clone(), event))),
                }
            }
        }
        for (source, event) in ready.drain(..) {
            // smol returns at the first error here, and forgets whom it was about to wake (`PARITY.md`, N14).
            if let Err(error) = source.deliver(self, tick, event, wakers) {
                result = Err(error);
            }
        }
        result
    }
}

/// The right to poll. One thread at a time has it.
pub(crate) struct Turn<'a> {
    reactor: &'a Reactor,
    round: MutexGuard<'a, Round>,
}

impl<'a> Turn<'a> {
    pub(crate) fn reactor(&self) -> &'a Reactor {
        self.reactor
    }

    /// The reactors whose dead man's switches the last rounds reported.
    #[allow(dead_code, reason = "only where pollers are nested (`watch/nested.rs`)")]
    pub(crate) fn take_switches(&mut self) -> Vec<usize> {
        std::mem::take(&mut self.round.switches)
    }

    /// One round: fires timers, waits for events, at most for `limit`, and wakes who waits for them. `asleep`: this is the reactor's
    /// own thread, which said that it sleeps ([`Reactor::begin_sleep`]).
    pub(crate) fn react(&mut self, limit: Option<Duration>, asleep: bool) -> io::Result<()> {
        let reactor = self.reactor;
        let mut wakers = Vec::new();
        let next = reactor.process_timers(&mut wakers);
        let timeout = match (next, limit) {
            (Some(next), Some(limit)) => Some(next.min(limit)),
            (next, limit) => next.or(limit),
        };
        let tick = reactor.ticker.fetch_add(1, Ordering::SeqCst).wrapping_add(1);
        self.round.events.clear();
        // Without time to wait, and with nothing there, the poller is not asked (`Peek`).
        let nothing = timeout.is_some_and(|timeout| timeout.is_zero()) && !reactor.peek.has_events();
        let waited = if nothing { Ok(0) } else { reactor.poller.wait(&mut self.round.events, timeout) };
        if asleep {
            reactor.left_poller();
        }
        let result = match waited {
            Ok(0) => {
                // Without a time to wait for it was a notification, and no timer has become due.
                if timeout.is_some_and(|timeout| !timeout.is_zero()) {
                    reactor.process_timers(&mut wakers);
                }
                Ok(())
            }
            Ok(_) => reactor.dispatch(&mut self.round, tick, &mut wakers).map(|timer| {
                if timer {
                    reactor.process_timers(&mut wakers);
                }
            }),
            Err(error) if error.kind() == io::ErrorKind::Interrupted => Ok(()),
            Err(error) => {
                // As in smol, an error of the poller is not fatal: the next round tries again. A short sleep keeps an error that stays
                // from taking a whole CPU.
                if asleep {
                    thread::sleep(Duration::from_millis(1));
                }
                Err(error)
            }
        };
        wake_all(wakers);
        result
    }

    /// The first part of a round, for the reactor's thread when it waits elsewhere than in this poller: wakes the timers that are
    /// due. Returns how long to wait for the next one, at most `limit`; `Some(0)` if some were due.
    #[allow(dead_code, reason = "only where pollers are nested (`watch/nested.rs`)")]
    pub(crate) fn fire_timers(&mut self, limit: Option<Duration>) -> Option<Duration> {
        let mut wakers = Vec::new();
        let next = self.reactor.process_timers(&mut wakers);
        wake_all(wakers);
        match (next, limit) {
            (Some(next), Some(limit)) => Some(next.min(limit)),
            (next, limit) => next.or(limit),
        }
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
