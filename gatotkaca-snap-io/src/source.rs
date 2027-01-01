//! One descriptor or socket in the reactor, and the futures that wait for it. Adapted from async-io's `reactor.rs`.

use std::fmt;
use std::future::Future;
use std::io;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll, Waker};

use adaptif_gatotkaca_runtime::readiness::RawSource;

use crate::lock;
use crate::poller::{self, Poller};
use crate::reactor::{Reactor, Stopped};
use crate::slab::Slab;
use crate::sync::Mutex;
use crate::sys::Watched;

pub(crate) const READ: usize = 0;
pub(crate) const WRITE: usize = 1;

/// A source of I/O events.
#[derive(Debug)]
pub(crate) struct Source {
    /// Open, and the same object, until [`remove`](Self::remove).
    raw: RawSource,
    pub(crate) key: usize,
    state: Mutex<State>,
}

#[derive(Debug)]
struct State {
    directions: [Direction; 2],
    /// In the poller, from [`Source::add`] to [`Source::remove`]. Outside of that `raw` may be closed.
    watched: Option<Watched>,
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
    /// Asks the poller for the directions somebody waits for. It answers with the state of the moment, and later with each change: also with
    /// those that come when nobody waits any more, and wake nobody.
    fn arm(&mut self, source: &Source, poller: &Poller) -> io::Result<()> {
        let [read, write] = &self.directions;
        let (readable, writable) = (!read.is_empty(), !write.is_empty());
        let Some(watched) = &mut self.watched else { return Ok(()) };
        poller.arm(watched, source.key, readable, writable)
    }

    /// Collects whoever waits, for either direction.
    fn drain_into(&mut self, wakers: &mut Vec<Waker>) {
        self.directions.iter_mut().for_each(|direction| direction.drain_into(wakers));
    }

    fn check(&self, reactor: &Reactor) -> io::Result<()> {
        if self.watched.is_none() || reactor.is_stopped() { Err(Stopped.into()) } else { Ok(()) }
    }
}

impl Source {
    /// # Safety
    /// `raw` is open and stays the same object until the source was taken out of the reactor (`Reactor::remove_io`).
    pub(crate) unsafe fn new(raw: RawSource, key: usize) -> Self {
        let state = State { directions: [Direction::new(), Direction::new()], watched: None };
        Self { raw, key, state: Mutex::new(state) }
    }

    pub(crate) fn add(&self, poller: &Poller) -> io::Result<()> {
        let mut state = lock(&self.state);
        // SAFETY: `raw` is open, and it is deleted from the poller before it is closed (the contract of `new`).
        state.watched = Some(unsafe { poller.add(self.raw, self.key) }?);
        Ok(())
    }

    /// Takes the source out of the poller, and collects whoever still holds a `Ready` of it, to learn that it is gone. Errors are ignored:
    /// this runs in destructors.
    pub(crate) fn remove(&self, poller: &Poller, wakers: &mut Vec<Waker>) {
        let mut state = lock(&self.state);
        if let Some(watched) = state.watched.take() {
            let _ = poller.delete(watched);
        }
        state.drain_into(wakers);
    }

    /// Notes an event of round `tick`, collects who waited for it, and asks again for a direction that others still wait for.
    pub(crate) fn deliver(&self, poller: &Poller, tick: usize, ready: poller::Ready, wakers: &mut Vec<Waker>) -> io::Result<()> {
        let mut state = lock(&self.state);
        for (direction, ready) in [(WRITE, ready.writable), (READ, ready.readable)] {
            if ready {
                state.directions[direction].tick = tick;
                state.directions[direction].drain_into(wakers);
            }
        }
        // Asks for less from now on, or again for a direction whose event was used up by those who no longer wait.
        if state.directions.iter().all(Direction::is_empty) {
            return Ok(());
        }
        let armed = state.arm(self, poller);
        if armed.is_err() {
            // No event would come for those who still wait: they are woken to ask again themselves, and get the error if it stays.
            state.drain_into(wakers);
        }
        armed
    }

    pub(crate) fn drain_into(&self, wakers: &mut Vec<Waker>) {
        lock(&self.state).drain_into(wakers);
    }

    /// Ready once an event came after the first of these calls. Keeps one waker: the last task to poll is woken, and one that it replaces
    /// is woken too, now.
    pub(crate) fn poll_ready(&self, reactor: &Reactor, direction: usize, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        let mut state = lock(&self.state);
        state.check(reactor)?;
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
        this.waker = Some(cx.waker().clone());
        this.ticks = Some((reactor.ticker(), this.tick));
        let armed = if was_empty { state.arm(self, &reactor.poller) } else { Ok(()) };
        // A waker left behind would make the next one to wait believe that the poller was asked.
        let refused = if armed.is_err() { state.directions[direction].waker.take() } else { None };
        drop(state);
        drop(refused);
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
    reactor: Arc<Reactor>,
    source: Arc<Source>,
    direction: usize,
    ticks: Option<(usize, usize)>,
    /// The key of its waker.
    index: Option<usize>,
}

impl Ready {
    pub(crate) fn new(reactor: Arc<Reactor>, source: Arc<Source>, direction: usize) -> Self {
        Self { reactor, source, direction, ticks: None, index: None }
    }
}

impl Future for Ready {
    type Output = io::Result<()>;

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        let this = &mut *self;
        let mut state = lock(&this.source.state);
        state.check(&this.reactor)?;
        let direction = &mut state.directions[this.direction];
        if this.ticks.is_some_and(|ticks| direction.is_new_since(ticks)) {
            return Poll::Ready(Ok(()));
        }
        let was_empty = direction.is_empty();
        let index = match this.index {
            Some(index) => index,
            None => {
                this.ticks = Some((this.reactor.ticker(), direction.tick));
                *this.index.insert(direction.wakers.insert_with(|_| None))
            }
        };
        let old = direction.wakers.get_mut(index).and_then(|waker| waker.replace(cx.waker().clone()));
        let armed = if was_empty { state.arm(&this.source, &this.reactor.poller) } else { Ok(()) };
        // As in `poll_ready`.
        let refused = if armed.is_err() { state.directions[this.direction].wakers.get_mut(index).and_then(Option::take) } else { None };
        drop(state);
        drop((old, refused));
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
