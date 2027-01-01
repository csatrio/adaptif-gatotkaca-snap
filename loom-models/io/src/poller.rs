//! The poller of the models, in the place of `gatotkaca-snap-io/src/poller.rs`, which is mio: loom cannot look into a wait of the system.
//!
//! It keeps to what that file says of mio. A wait ends with an event or with `notify`, which is kept for the next wait if nobody waits. An
//! object tells of a change once (`Os::set`), and of its state of the moment whenever it is armed. What is not armed tells of nothing.

use std::io;
use std::sync::Arc;
use std::time::Duration;

use adaptif_gatotkaca_runtime::readiness::RawSource;
use loom::sync::{Condvar, Mutex};

use crate::sys::Watched;

pub(crate) const SIGNAL_KEY: usize = usize::MAX - 1;

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(crate) struct Ready {
    pub(crate) readable: bool,
    pub(crate) writable: bool,
}

impl Ready {
    fn and(self, other: Self) -> Self {
        Self { readable: self.readable && other.readable, writable: self.writable && other.writable }
    }

    fn any(self) -> bool {
        self.readable || self.writable
    }
}

/// The system, as the models see it.
#[derive(Debug, Default)]
pub(crate) struct Os {
    state: Mutex<State>,
    changed: Condvar,
}

#[derive(Debug, Default)]
struct State {
    notified: bool,
    /// What each object is, watched or not.
    objects: Vec<(RawSource, Ready)>,
    watched: Vec<Entry>,
    /// Events that no wait has taken yet.
    events: Vec<(usize, Ready)>,
    /// `arm` fails while this is set.
    refuses: bool,
}

#[derive(Debug)]
struct Entry {
    raw: RawSource,
    key: usize,
    interest: Ready,
}

impl State {
    fn is(&self, raw: RawSource) -> Ready {
        self.objects.iter().find(|(object, _)| *object == raw).map(|(_, ready)| *ready).unwrap_or_default()
    }

    /// Tells of `raw`, if somebody asked for what it is.
    fn tell(&mut self, raw: RawSource) -> bool {
        let is = self.is(raw);
        let told: Vec<_> = self.watched.iter().filter(|entry| entry.raw == raw).map(|entry| (entry.key, entry.interest.and(is))).collect();
        let told: Vec<_> = told.into_iter().filter(|(_, ready)| ready.any()).collect();
        let any = !told.is_empty();
        self.events.extend(told);
        any
    }
}

impl Os {
    /// `raw` becomes this: an edge, told once to whoever is armed for it.
    pub(crate) fn set(&self, raw: RawSource, readable: bool, writable: bool) {
        let mut state = self.state.lock().unwrap();
        state.objects.retain(|(object, _)| *object != raw);
        state.objects.push((raw, Ready { readable, writable }));
        if state.tell(raw) {
            self.changed.notify_all();
        }
    }

    /// From now on `arm` fails, or works again.
    pub(crate) fn refuse(&self, refuses: bool) {
        self.state.lock().unwrap().refuses = refuses;
    }

    /// How many objects are watched.
    pub(crate) fn watched(&self) -> usize {
        self.state.lock().unwrap().watched.len()
    }
}

#[derive(Debug)]
pub(crate) struct Poller {
    os: Arc<Os>,
}

#[derive(Debug)]
pub(crate) struct Waiter {
    os: Arc<Os>,
    events: Vec<(usize, Ready)>,
}

impl Poller {
    pub(crate) fn new() -> io::Result<(Self, Waiter)> {
        let os = Arc::new(Os::default());
        Ok((Self { os: os.clone() }, Waiter { os, events: Vec::new() }))
    }

    pub(crate) fn os(&self) -> Arc<Os> {
        self.os.clone()
    }

    pub(crate) fn notify(&self) -> io::Result<()> {
        self.os.state.lock().unwrap().notified = true;
        self.os.changed.notify_all();
        Ok(())
    }

    /// As mio: it cannot watch for nothing, so it watches for reading until the first `arm`.
    ///
    /// # Safety
    /// None here; the signature is that of the real one.
    pub(crate) unsafe fn add(&self, raw: RawSource, key: usize) -> io::Result<Watched> {
        let mut state = self.os.state.lock().unwrap();
        state.watched.push(Entry { raw, key, interest: Ready { readable: true, writable: false } });
        if state.tell(raw) {
            self.os.changed.notify_all();
        }
        Ok(Watched(raw))
    }

    pub(crate) fn arm(&self, watched: &mut Watched, key: usize, readable: bool, writable: bool) -> io::Result<()> {
        let mut state = self.os.state.lock().unwrap();
        if state.refuses {
            return Err(io::Error::from_raw_os_error(24));
        }
        let interest = if readable || writable { Ready { readable, writable } } else { Ready { readable: true, writable: false } };
        for entry in state.watched.iter_mut().filter(|entry| entry.raw == watched.0) {
            entry.key = key;
            entry.interest = interest;
        }
        if state.tell(watched.0) {
            self.os.changed.notify_all();
        }
        Ok(())
    }

    /// From here on no wait takes an event of it. One that a wait has taken already is still dispatched.
    pub(crate) fn delete(&self, watched: Watched) -> io::Result<()> {
        let mut state = self.os.state.lock().unwrap();
        let keys: Vec<_> = state.watched.iter().filter(|entry| entry.raw == watched.0).map(|entry| entry.key).collect();
        state.watched.retain(|entry| entry.raw != watched.0);
        state.events.retain(|(key, _)| !keys.contains(key));
        Ok(())
    }
}

impl Waiter {
    /// Without a limit, or with one that is not zero, it waits until there is something: loom has no time.
    pub(crate) fn wait(&mut self, timeout: Option<Duration>) -> io::Result<bool> {
        let mut state = self.os.state.lock().unwrap();
        if timeout != Some(Duration::ZERO) {
            while !state.notified && state.events.is_empty() {
                state = self.os.changed.wait(state).unwrap();
            }
        }
        state.notified = false;
        self.events = std::mem::take(&mut state.events);
        Ok(!self.events.is_empty())
    }

    pub(crate) fn events(&self) -> impl Iterator<Item = (usize, Ready)> {
        self.events.iter().copied()
    }
}
