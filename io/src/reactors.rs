//! The reactors of one runtime: one for each thread that sleeps in a poller of its own.
//!
//! A worker of the runtime owns the reactor with its index: it [`enter`](Reactors::enter)s it, sleeps in it and looks at it between tasks.
//! What such a thread registers, a socket at its first wait or a timer, goes to its own reactor, so the event wakes that same thread and no
//! other. A thread that owns none gets one of the workers' in turn; it waits parked ([`Parker`](crate::Parker)) and never polls.
//!
//! While the owner of a reactor runs tasks it does not look at it, so another thread does: `watch`.

use std::cell::Cell;
use std::io;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, OnceLock};
use std::task::Waker;
use std::time::{Duration, Instant};

use polling::Poller;

use crate::reactor::{Reactor, Shared, Stopped};
use crate::watch::{self, Watched};

thread_local! {
    /// The reactor this thread owns: which set, and which one of it. Sets count from 1.
    static HERE: Cell<(u64, usize)> = const { Cell::new((0, 0)) };
}

/// The reactors of one runtime.
#[derive(Debug)]
pub struct Reactors {
    /// Which set of the process.
    family: u64,
    /// Those of the workers.
    list: Box<[Arc<Reactor>]>,
    /// Those of the threads of pinned tasks, made with the thread. Their indices follow the workers'.
    pinned: Box<[OnceLock<Arc<Reactor>>]>,
    /// Whose turn it is to take what a thread without a reactor registers.
    next: AtomicUsize,
    shared: Arc<Shared>,
}

/// A timer that is set: where, and its number there.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct TimerId {
    reactor: usize,
    id: u64,
}

impl Reactors {
    /// `count` reactors, at least one, that nobody sleeps in yet. With more than one, each is watched while its thread is busy.
    ///
    /// # Errors
    ///
    /// The system's error if it gives no poller.
    pub fn new(count: usize) -> io::Result<Arc<Self>> {
        static FAMILIES: AtomicU64 = AtomicU64::new(1);
        let count = count.max(1);
        let pollers = (0..count).map(|_| Poller::new().map(Arc::new)).collect::<io::Result<Vec<_>>>()?;
        let watched = watch::watch(&pollers)?;
        let shared = Arc::new(Shared::default());
        let list = pollers.into_iter().zip(watched).enumerate();
        let list = list.map(|(index, (poller, watched))| Reactor::new(index, poller, watched, shared.clone()).map(Arc::new));
        Ok(Arc::new(Self {
            family: FAMILIES.fetch_add(1, Ordering::Relaxed),
            list: list.collect::<io::Result<_>>()?,
            pinned: (0..count).map(|_| OnceLock::new()).collect(),
            next: AtomicUsize::new(0),
            shared,
        }))
    }

    /// How many reactors the workers have.
    pub fn len(&self) -> usize {
        self.list.len()
    }

    /// Never: there is at least one.
    pub fn is_empty(&self) -> bool {
        self.list.is_empty()
    }

    /// The reactor of the thread of pinned tasks number `slot`, made if this is the first call: its index. Nobody watches it: its tasks
    /// run on that thread alone.
    ///
    /// # Errors
    ///
    /// The system's error if it gives no poller.
    ///
    /// # Panics
    ///
    /// If there is no such slot: there are as many as workers.
    pub fn pinned(&self, slot: usize) -> io::Result<usize> {
        let index = self.list.len() + slot;
        if self.pinned[slot].get().is_none() {
            let reactor = Reactor::new(index, Arc::new(Poller::new()?), Watched::alone(), self.shared.clone())?;
            // Of two threads here at once one drops its reactor again, unused.
            let _ = self.pinned[slot].set(Arc::new(reactor));
        }
        Ok(index)
    }

    pub(crate) fn get(&self, index: usize) -> &Arc<Reactor> {
        let reactor = self.list.get(index).or_else(|| self.pinned.get(index - self.list.len()).and_then(OnceLock::get));
        let Some(reactor) = reactor else { unreachable!("an index is only given out for a reactor that was made") };
        reactor
    }

    fn all(&self) -> impl Iterator<Item = &Arc<Reactor>> {
        self.list.iter().chain(self.pinned.iter().filter_map(OnceLock::get))
    }

    /// The reactor of the signals.
    pub(crate) fn first(&self) -> &Arc<Reactor> {
        &self.list[0]
    }

    // ===== the reactor of a thread =====

    /// The calling thread owns reactor `index` from now on, until it [`leave`](Self::leave)s: what it registers goes there.
    pub fn enter(&self, index: usize) {
        let _ = HERE.try_with(|here| here.set((self.family, index)));
    }

    /// The calling thread owns no reactor any more.
    pub fn leave() {
        let _ = HERE.try_with(|here| here.set((0, 0)));
    }

    /// The reactor of the calling thread, or for a thread that has none here the next of the workers' in turn. Whether it is its own.
    pub(crate) fn here(&self) -> (&Arc<Reactor>, bool) {
        match HERE.try_with(Cell::get) {
            Ok((family, index)) if family == self.family => (self.get(index), true),
            _ => (&self.list[self.next.fetch_add(1, Ordering::Relaxed) % self.list.len()], false),
        }
    }

    /// Ends the sleep of the thread of reactor `index`, or keeps its next one from waiting. From any thread.
    pub fn wake(&self, index: usize) {
        self.get(index).wake();
    }

    /// The thread of reactor `index` is about to run tasks: from now on, until it sleeps, whoever watches the reactor is told of its
    /// events and of its first timer. For the thread that owns the reactor.
    pub fn busy(&self, index: usize) {
        let reactor = self.get(index);
        reactor.watched.on_busy(&self.list, reactor);
    }

    /// The thread of reactor `index` runs no tasks any more, and does not sleep there either: it ends. Nobody has to look for it.
    pub fn rest(&self, index: usize) {
        let reactor = self.get(index);
        let _turn = reactor.lock();
        reactor.watched.on_idle(reactor);
    }

    /// Waits in reactor `index` until its thread is woken, an event or a timer of its own came, one came for a reactor it watches, or
    /// `deadline`. Returns at once if the thread was woken since its last sleep. For the thread that owns the reactor; what it finds
    /// is woken on it.
    pub fn sleep(&self, index: usize, deadline: Option<Instant>) {
        let reactor = self.get(index);
        // Whoever watches this reactor is in the middle of a round at most: it never waits with the turn.
        let mut turn = reactor.lock();
        if !reactor.begin_sleep() {
            reactor.end_sleep();
            return;
        }
        // With the turn: whoever watches arms its watch under it, and only for a busy reactor.
        reactor.watched.on_idle(reactor);
        let limit = deadline.map(|deadline| deadline.saturating_duration_since(Instant::now()));
        reactor.watched.wait(&self.list, &mut turn, limit);
        drop(turn);
        reactor.end_sleep();
    }

    /// Handles the events and timers of reactor `index` that are there, and those of the reactors it watches. Does not wait. For the
    /// thread that owns the reactor, between two tasks.
    pub fn look(&self, index: usize) {
        let reactor = self.get(index);
        // Without the turn the thread that watches is at it.
        let turn = reactor.try_lock().map(|mut turn| {
            let _ = turn.react(Some(Duration::ZERO), false);
            reactor.watched.after_look(reactor);
            turn
        });
        reactor.watched.look(&self.list, turn);
    }

    // ===== timers =====

    /// Wakes `waker` at `when`, once, from the reactor of the calling thread.
    ///
    /// # Errors
    ///
    /// If the reactors have been stopped.
    pub fn insert_timer(&self, when: Instant, waker: &Waker) -> Result<TimerId, Stopped> {
        let (reactor, is_own) = self.here();
        reactor.insert_timer(when, waker, is_own).map(|id| TimerId { reactor: reactor.index, id })
    }

    /// Takes a timer out, from any thread. One that has fired is gone already.
    pub fn remove_timer(&self, when: Instant, timer: TimerId) {
        self.get(timer.reactor).remove_timer(when, timer.id);
    }

    // ===== ending =====

    /// Whoever waits for a source is woken and gets an error; a timer is woken and finds the reactors stopped. A thread that sleeps in
    /// one of them sleeps on until it is woken.
    pub fn stop(&self) {
        self.shared.stopped.store(true, Ordering::SeqCst);
        self.all().for_each(|reactor| reactor.release_waiters());
    }

    /// Whether [`stop`](Self::stop) was called.
    pub fn is_stopped(&self) -> bool {
        self.shared.stopped.load(Ordering::SeqCst)
    }

    /// Makes the interface's `register` fail from now on. Everything else goes on.
    pub fn refuse_registrations(&self) {
        self.shared.refuses.store(true, Ordering::SeqCst);
    }

    pub(crate) fn refuses_registrations(&self) -> bool {
        self.shared.refuses.load(Ordering::SeqCst)
    }

    // ===== for tests and measurements =====

    /// How often the threads of the reactors came back from a wait, all together.
    #[doc(hidden)]
    pub fn wake_ups(&self) -> usize {
        self.all().map(|reactor| reactor.wake_ups()).sum()
    }

    /// How often the thread of reactor `index` came back from a wait.
    #[doc(hidden)]
    pub fn wake_ups_of(&self, index: usize) -> usize {
        self.get(index).wake_ups()
    }

    /// How many sources are in reactor `index`.
    #[doc(hidden)]
    pub fn sources(&self, index: usize) -> usize {
        self.get(index).sources()
    }

    /// Which reactor a timer is in.
    #[doc(hidden)]
    pub fn reactor_of(timer: TimerId) -> usize {
        timer.reactor
    }
}
