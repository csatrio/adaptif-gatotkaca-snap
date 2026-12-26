//! One descriptor or socket in a reactor, and the futures that wait for it. Adapted from async-io's `reactor.rs`.
//!
//! A source is in no reactor when it is made. It joins one at its first wait: that of the thread that polls then
//! ([`Reactors::here`]), where the event will be seen. Which one is part of its state, under its lock, so it can change while nobody waits.
//!
//! Lock order: the state of a source, then the table of sources of a reactor. A round takes the sources out of the table before it locks
//! any of them.

use std::fmt;
use std::future::Future;
use std::io;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::pin::Pin;
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll, Waker};

use adaptif_gatotkaca_runtime::readiness::RawSource;
use polling::Event;

use crate::reactor::{Reactor, Stopped, interest};
use crate::reactors::Reactors;
use crate::slab::Slab;
use crate::{lock, sys};

pub(crate) const READ: usize = 0;
pub(crate) const WRITE: usize = 1;

/// A source of I/O events.
#[derive(Debug)]
pub(crate) struct Source {
    /// Open, and the same object, until [`remove`](Self::remove).
    raw: RawSource,
    state: Mutex<State>,
}

#[derive(Debug)]
struct State {
    directions: [Direction; 2],
    /// The reactor it is in, once it has waited.
    home: Option<Home>,
    /// Out for good: `raw` may be closed.
    removed: bool,
}

/// Where a source is.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct Home {
    /// Which of the reactors.
    reactor: usize,
    /// Its key in that one's table and poller.
    key: usize,
}

#[derive(Debug)]
struct Direction {
    /// The last round that delivered an event.
    tick: usize,
    /// What `poll_ready` remembers of the time it began to wait: the round then, and `tick` then.
    ticks: Option<(usize, usize)>,
    /// The waker of `poll_ready`, the last one to call it.
    waker: Option<Waker>,
    /// The wakers of the [`Ready`] futures, any number.
    wakers: Slab<Option<Waker>>,
}

impl Direction {
    const fn new() -> Self {
        Self { tick: 0, ticks: None, waker: None, wakers: Slab::new() }
    }

    /// Whether nobody waits.
    fn is_empty(&self) -> bool {
        self.waker.is_none() && self.wakers.iter().all(Option::is_none)
    }

    fn drain_into(&mut self, wakers: &mut Vec<Waker>) {
        wakers.extend(self.waker.take());
        wakers.extend(self.wakers.iter_mut().filter_map(Option::take));
    }

    /// Whether an event came in a later round than the one the waiter began in.
    fn is_new_since(&self, (round, tick): (usize, usize)) -> bool {
        self.tick != round && self.tick != tick
    }
}

impl State {
    /// The event that asks for the directions somebody waits for.
    fn interest(&self, key: usize) -> Event {
        let [read, write] = &self.directions;
        interest(key, !read.is_empty(), !write.is_empty())
    }

    /// Asks the poller for the directions somebody waits for. The poller forgets it with the first event.
    fn arm(&self, source: &Source, reactor: &Reactor, key: usize) -> io::Result<()> {
        // SAFETY: the source was not removed: every caller checks that under the lock this borrow comes from.
        let borrowed = unsafe { sys::borrow(&source.raw) };
        reactor.poller.modify(borrowed, self.interest(key))
    }

    fn check(&self, reactors: &Reactors) -> io::Result<()> {
        if self.removed || reactors.is_stopped() { Err(Stopped.into()) } else { Ok(()) }
    }

    /// The reactor the source is in, and its key there. One that is in none joins that of the calling thread: its table, not yet its
    /// poller, which [`settle`](Self::settle) does once the waker is in place. `true` if it joined just now.
    fn home<'a>(&mut self, source: &Arc<Source>, reactors: &'a Reactors) -> (&'a Reactor, usize, bool) {
        if let Some(home) = self.home {
            return (reactors.get(home.reactor), home.key, false);
        }
        let (reactor, _) = reactors.here();
        let key = reactor.insert_source(source.clone());
        self.home = Some(Home { reactor: reactor.index, key });
        (reactor, key, true)
    }

    /// After a waker was put in place: adds a source that `joined` to the poller with what is waited for, or asks the poller again if
    /// `was_empty`, when nobody waited for this direction before. A source that the poller refuses is in no reactor again.
    fn settle(&mut self, source: &Source, reactor: &Reactor, key: usize, joined: bool, was_empty: bool) -> io::Result<()> {
        if !joined {
            return if was_empty { self.arm(source, reactor, key) } else { Ok(()) };
        }
        // SAFETY: `raw` is open, and it is deleted from the poller before it is closed (the contract of `Source::new`).
        let added = unsafe { reactor.poller.add(source.raw, self.interest(key)) };
        if added.is_err() {
            // Not deleted from the poller: it may hold this descriptor for another source.
            reactor.remove_source(key);
            self.home = None;
        }
        added
    }
}

impl Source {
    /// A source that is in no reactor yet.
    ///
    /// # Safety
    /// `raw` is open and stays the same object until the source was [`remove`](Self::remove)d.
    pub(crate) unsafe fn new(raw: RawSource) -> Arc<Self> {
        let state = State { directions: [Direction::new(), Direction::new()], home: None, removed: false };
        Arc::new(Self { raw, state: Mutex::new(state) })
    }

    /// Takes the source out of its reactor, for good. Afterwards nothing here uses its descriptor any more. Errors are ignored: this
    /// runs in destructors.
    pub(crate) fn remove(&self, reactors: &Reactors) {
        let mut state = lock(&self.state);
        if !std::mem::replace(&mut state.removed, true)
            && let Some(home) = state.home.take()
        {
            let reactor = reactors.get(home.reactor);
            // SAFETY: not removed until now, so `raw` is still open.
            let _ = reactor.poller.delete(unsafe { sys::borrow(&self.raw) });
            reactor.remove_source(home.key);
        }
        let mut wakers = Vec::new();
        state.directions.iter_mut().for_each(|direction| direction.drain_into(&mut wakers));
        drop(state);
        // Whoever still holds a `Ready` of it learns that it is gone.
        wakers.into_iter().for_each(|waker| drop(catch_unwind(AssertUnwindSafe(|| waker.wake()))));
    }

    /// Notes an event of round `tick` of `reactor`, collects who waited for it, and asks again for a direction that others still wait
    /// for.
    pub(crate) fn deliver(&self, reactor: &Reactor, tick: usize, event: Event, wakers: &mut Vec<Waker>) -> io::Result<()> {
        let mut state = lock(&self.state);
        // It left this reactor, or the key was its own once and belongs to another now: a wake-up for nothing, which is not passed on.
        if state.home != Some(Home { reactor: reactor.index, key: event.key }) {
            return Ok(());
        }
        for (direction, ready) in [(WRITE, event.writable), (READ, event.readable)] {
            if ready {
                state.directions[direction].tick = tick;
                state.directions[direction].drain_into(wakers);
            }
        }
        // For example both were asked for, and only one came: the poller has forgotten the other.
        if state.directions.iter().all(Direction::is_empty) { Ok(()) } else { state.arm(self, reactor, event.key) }
    }

    pub(crate) fn drain_into(&self, wakers: &mut Vec<Waker>) {
        lock(&self.state).directions.iter_mut().for_each(|direction| direction.drain_into(wakers));
    }

    /// Ready once an event came after the first of these calls. Keeps one waker: the last task to poll is woken, and one that it replaces
    /// is woken too, now.
    pub(crate) fn poll_ready(self: &Arc<Self>, reactors: &Reactors, direction: usize, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        let mut state = lock(&self.state);
        state.check(reactors)?;
        let this = &mut state.directions[direction];
        if let Some(ticks) = this.ticks
            && this.is_new_since(ticks)
        {
            this.ticks = None;
            return Poll::Ready(Ok(()));
        }
        let was_empty = this.is_empty();
        let mut replaced = None;
        if let Some(waker) = this.waker.take() {
            if waker.will_wake(cx.waker()) {
                this.waker = Some(waker);
                return Poll::Pending;
            }
            replaced = Some(waker);
        }
        let (reactor, key, joined) = state.home(self, reactors);
        let this = &mut state.directions[direction];
        this.waker = Some(cx.waker().clone());
        this.ticks = Some((reactor.ticker(), this.tick));
        let armed = state.settle(self, reactor, key, joined, was_empty);
        if joined && armed.is_err() {
            // Nothing will wake it.
            let this = &mut state.directions[direction];
            (this.waker, this.ticks) = (None, None);
        }
        drop(state);
        if let Some(waker) = replaced {
            let _ = catch_unwind(AssertUnwindSafe(|| waker.wake()));
        }
        armed?;
        Poll::Pending
    }
}

/// Completes once its source may be readable, or writable. Any number of them may wait for one source.
#[must_use = "futures do nothing unless polled"]
pub struct Ready {
    reactors: Arc<Reactors>,
    source: Arc<Source>,
    direction: usize,
    ticks: Option<(usize, usize)>,
    /// The key of its waker.
    index: Option<usize>,
}

impl Ready {
    pub(crate) fn new(reactors: Arc<Reactors>, source: Arc<Source>, direction: usize) -> Self {
        Self { reactors, source, direction, ticks: None, index: None }
    }
}

impl Future for Ready {
    type Output = io::Result<()>;

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        let this = &mut *self;
        let mut state = lock(&this.source.state);
        state.check(&this.reactors)?;
        let direction = &mut state.directions[this.direction];
        if this.ticks.is_some_and(|ticks| direction.is_new_since(ticks)) {
            return Poll::Ready(Ok(()));
        }
        let was_empty = direction.is_empty();
        let (reactor, key, joined) = state.home(&this.source, &this.reactors);
        let direction = &mut state.directions[this.direction];
        let index = match this.index {
            Some(index) => index,
            None => {
                this.ticks = Some((reactor.ticker(), direction.tick));
                *this.index.insert(direction.wakers.insert_with(|_| None))
            }
        };
        let old = direction.wakers.get_mut(index).and_then(|waker| waker.replace(cx.waker().clone()));
        let armed = state.settle(&this.source, reactor, key, joined, was_empty);
        if joined && armed.is_err() {
            // Nothing will wake it: the next poll begins anew.
            drop(state.directions[this.direction].wakers.remove(index));
            (this.index, this.ticks) = (None, None);
        }
        drop(state);
        drop(old);
        armed?;
        Poll::Pending
    }
}

impl Drop for Ready {
    fn drop(&mut self) {
        if let Some(index) = self.index {
            let waker = lock(&self.source.state).directions[self.direction].wakers.remove(index);
            drop(waker);
        }
    }
}

impl fmt::Debug for Ready {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Ready").field("writable", &(self.direction == WRITE)).finish_non_exhaustive()
    }
}
