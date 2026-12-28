//! `mio` behind the few calls the reactor needs.
//!
//! mio is edge-triggered: it tells of a change once, and not of a state that lasts. The reactor needs the state of the moment each time
//! somebody begins to wait, and gets it by registering the source again: epoll, kqueue and AFD all look at the source then, and report it if
//! it is ready.

use std::io;
use std::time::Duration;

use adaptif_gatotkaca_runtime::readiness::RawSource;
use mio::event::Event;
use mio::{Events, Interest, Poll, Registry, Token, Waker};

use crate::sys::Watched;

/// The key of the event that [`Poller::notify`] makes. Sources count up from zero.
const NOTIFY_KEY: usize = usize::MAX;
/// The key of the reactor's end of the socket pair for signals.
pub(crate) const SIGNAL_KEY: usize = usize::MAX - 1;

/// How many events one round takes, as in `polling`. The next round takes the rest.
const EVENTS: usize = 1024;

/// What every thread may use: changes what is watched, and ends a wait.
#[derive(Debug)]
pub(crate) struct Poller {
    registry: Registry,
    waker: Waker,
}

/// What only the thread that polls uses.
#[derive(Debug)]
pub(crate) struct Waiter {
    poll: Poll,
    events: Events,
}

impl Poller {
    pub(crate) fn new() -> io::Result<(Self, Waiter)> {
        let poll = Poll::new()?;
        let registry = poll.registry().try_clone()?;
        let waker = Waker::new(&registry, Token(NOTIFY_KEY))?;
        Ok((Self { registry, waker }, Waiter { poll, events: Events::with_capacity(EVENTS) }))
    }

    /// Ends the wait of the thread that polls, or the next one.
    pub(crate) fn notify(&self) -> io::Result<()> {
        self.waker.wake()
    }

    /// Begins to watch `raw`. mio cannot watch for nothing, so until the first [`arm`](Self::arm) there may be events that nobody waits for.
    ///
    /// # Safety
    /// `raw` stays open until [`delete`](Self::delete), or until the poller is gone.
    pub(crate) unsafe fn add(&self, raw: RawSource, key: usize) -> io::Result<Watched> {
        // SAFETY: the caller's contract.
        let mut watched = unsafe { Watched::new(raw) };
        self.registry.register(&mut watched, Token(key), Interest::READABLE)?;
        Ok(watched)
    }

    /// Asks for these directions, at least one of them, and for an event at once if one is ready already.
    pub(crate) fn arm(&self, watched: &mut Watched, key: usize, readable: bool, writable: bool) -> io::Result<()> {
        let interest = match (readable, writable) {
            (true, true) => Interest::READABLE | Interest::WRITABLE,
            (false, true) => Interest::WRITABLE,
            _ => Interest::READABLE,
        };
        self.registry.reregister(watched, Token(key), interest)
    }

    pub(crate) fn delete(&self, mut watched: Watched) -> io::Result<()> {
        self.registry.deregister(&mut watched)
    }
}

impl Waiter {
    /// Waits for events, at most for `timeout`, which epoll and Windows round up to a millisecond (docs/QA.md, R93). `false` if there are none:
    /// it was notified, or out of time.
    pub(crate) fn wait(&mut self, timeout: Option<Duration>) -> io::Result<bool> {
        self.poll.poll(&mut self.events, timeout)?;
        Ok(self.events().next().is_some())
    }

    /// What the last wait found, with the key of each.
    pub(crate) fn events(&self) -> impl Iterator<Item = (usize, Ready)> {
        let events = self.events.iter().map(|event| (event.token().0, Ready::from(event)));
        events.filter(|(key, _)| *key != NOTIFY_KEY)
    }
}

/// The directions of an event. An error or a hang-up is for both: the operation will tell.
#[derive(Debug, Clone, Copy)]
pub(crate) struct Ready {
    pub(crate) readable: bool,
    pub(crate) writable: bool,
}

impl From<&Event> for Ready {
    fn from(event: &Event) -> Self {
        Self {
            readable: event.is_readable() || event.is_read_closed() || event.is_error(),
            writable: event.is_writable() || event.is_write_closed() || event.is_error(),
        }
    }
}
