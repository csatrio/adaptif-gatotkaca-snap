//! Who polls. Adapted from async-io's `driver.rs`.
//!
//! A thread that has nothing to do polls the reactor itself while it waits ([`Parker`]), so the thread that sees an event is the one that
//! handles it. One thread at a time polls; the others sleep. [`Reactor::run`] is the thread of the reactor's own, which steps in when nobody
//! else has polled for a while.
//!
//! A thread with a `Parker` also drives its own timers (`crate::timer::local`), with or without the turn: it waits no longer than until the
//! first of them.

use std::cell::Cell;
use std::ptr;
use std::sync::Arc;
use std::task::{Wake, Waker};
use std::time::Duration;

use crate::timer::local;

use crate::lock;
use crate::reactor::Reactor;
use crate::sync::thread::{self, Thread};
use crate::sync::{AtomicBool, Condvar, Instant, Mutex, Ordering, PoisonError, thread_local};

/// How long a thread polls without being woken itself. The events are then clearly those of others.
const HOGGING: Duration = Duration::from_micros(500);
/// How long the reactor's own thread sleeps between two looks while others poll, in microseconds; after the last, [`LONGEST_SLEEP`].
const SLEEPS: [u64; 6] = [50, 75, 100, 250, 500, 750];
/// In smol it goes on to 10 ms. There a worker that takes a task always wakes another, which polls in its place. Here it does not, which
/// makes a round trip a quarter shorter, so this thread has to notice sooner that nobody polls: when a task computes for long.
const LONGEST_SLEEP: u64 = 1_000;

thread_local! {
    /// The address of the reactor that this thread has the turn to poll, 0 if none.
    static POLLS: Cell<usize> = const { Cell::new(0) };
}

/// Lets the reactor's own thread sleep, and wakes it.
#[derive(Debug, Default)]
pub(crate) struct Helper {
    called: Mutex<bool>,
    changed: Condvar,
}

impl Helper {
    pub(crate) fn call(&self) {
        *lock(&self.called) = true;
        self.changed.notify_one();
    }

    /// `true` if it was called, before or during the wait.
    fn sleep(&self, time: Duration) -> bool {
        let called = lock(&self.called);
        let (mut called, _) = self.changed.wait_timeout_while(called, time, |called| !*called).unwrap_or_else(PoisonError::into_inner);
        std::mem::take(&mut *called)
    }
}

impl Reactor {
    /// Whether this thread has the turn to poll, in a [`Parker`]: so it is while it wakes whoever waited for an event or for a timer of the
    /// thread. It must not wait then for a thread that may want the turn, as that of [`run`](Self::run) does.
    pub fn is_polled_here(&self) -> bool {
        POLLS.with(Cell::get) == address(self)
    }

    /// Polls on the calling thread whenever nobody else does, until [`stop`](Self::stop). Without any [`Parker`] it always polls.
    pub fn run(&self) {
        // The last round seen, and how often this thread slept since it last polled.
        let mut last_tick = 0;
        let mut sleeps = 0;
        while !self.is_stopped() {
            let tick = self.ticker();
            if last_tick == tick {
                // After some sleeps it stops looking, and waits for its turn: it then steps in as soon as a thread stops polling.
                let turn = if sleeps > SLEEPS.len() { Some(self.lock()) } else { self.try_lock() };
                if let Some(mut turn) = turn
                    && !self.is_stopped()
                {
                    // As in smol, an error of the poller is not fatal: the next round tries again. A short sleep keeps an error that stays
                    // from taking a whole CPU.
                    if turn.react(None).is_err() {
                        thread::sleep(Duration::from_millis(1));
                    }
                    drop(turn);
                    last_tick = self.ticker();
                    sleeps = 0;
                }
            } else {
                last_tick = tick;
            }
            if self.parkers.load(Ordering::SeqCst) > 0 {
                let time = SLEEPS.get(sleeps).copied().unwrap_or(LONGEST_SLEEP);
                if self.helper.sleep(Duration::from_micros(time)) {
                    last_tick = self.ticker();
                    sleeps = 0;
                } else {
                    sleeps += 1;
                }
            }
        }
        self.release_waiters();
    }
}

/// Lets the thread that made it wait, and polls the reactor meanwhile if nobody else does. The thread drives its own timers while it has one.
///
/// While there is one, the reactor's own thread holds back.
#[derive(Debug)]
pub struct Parker {
    state: Arc<State>,
    waker: Waker,
    /// It keeps the parker on the thread that made it, too.
    _local: local::LocalDriver,
}

#[derive(Debug)]
struct State {
    thread: Thread,
    reactor: Arc<Reactor>,
    /// Woken, and not yet seen. The park token of the thread alone is not enough: std's own locks may use it up.
    woken: AtomicBool,
    /// The thread is polling, so unparking it does nothing: the poller has to be notified.
    polls: AtomicBool,
}

impl State {
    fn take_woken(&self) -> bool {
        self.woken.swap(false, Ordering::SeqCst)
    }
}

impl Wake for State {
    fn wake(self: Arc<Self>) {
        self.wake_by_ref();
    }

    fn wake_by_ref(self: &Arc<Self>) {
        if self.woken.swap(true, Ordering::SeqCst) {
            return;
        }
        // Whichever is read here, the thread looks at `woken` after it changed `polls`.
        if !self.polls.load(Ordering::SeqCst) {
            self.thread.unpark();
        } else if !self.reactor.is_polled_here() {
            self.reactor.notify();
        }
        // Else this is that same thread, in the middle of a round: it looks when the round ends.
    }
}

fn address(reactor: &Reactor) -> usize {
    ptr::from_ref(reactor).addr()
}

/// Says that this thread has the turn to poll `reactor`, until dropped.
struct Polling(usize);

impl Polling {
    fn start(reactor: &Reactor) -> Self {
        Self(POLLS.with(|polls| polls.replace(address(reactor))))
    }
}

impl Drop for Polling {
    fn drop(&mut self) {
        POLLS.with(|polls| polls.set(self.0));
    }
}

impl Parker {
    /// For the calling thread.
    pub fn new(reactor: &Arc<Reactor>) -> Self {
        reactor.parkers.fetch_add(1, Ordering::SeqCst);
        let state = Arc::new(State {
            thread: thread::current(),
            reactor: reactor.clone(),
            woken: AtomicBool::new(false),
            polls: AtomicBool::new(false),
        });
        Self { waker: Waker::from(state.clone()), state, _local: local::enter() }
    }

    /// Ends [`park`](Self::park), or keeps the next one from waiting.
    pub fn waker(&self) -> &Waker {
        &self.waker
    }

    /// Handles the events that are there, unless another thread is at it, and the timers of this thread. Does not wait.
    pub fn poll(&self) {
        let reactor = &*self.state.reactor;
        if let Some(mut turn) = reactor.try_lock() {
            let _polling = Polling::start(reactor);
            // An error of the poller is not fatal, as in `run`: the next round tries again, and who waits for a source that is refused is told.
            let _ = turn.react(Some(Duration::ZERO));
        }
        local::process();
    }

    /// Waits until the waker is woken, at most until `deadline`. If it was woken already, only [`poll`](Self::poll)s.
    pub fn park(&self, deadline: Option<Instant>) {
        let state = &*self.state;
        if state.take_woken() {
            self.poll();
            return;
        }
        // A turn is given back before the thread sleeps.
        let polled = match state.reactor.try_lock() {
            Some(mut turn) => self.poll_until_woken(&mut turn, deadline),
            None => Polled::NotMine,
        };
        match polled {
            Polled::Done => return,
            // Somebody has to go on: whoever sleeps already does not notice that this thread stops.
            Polled::Hogged => state.reactor.helper.call(),
            Polled::NotMine => {}
        }
        while !state.take_woken() {
            let now = Instant::now();
            if deadline.is_some_and(|deadline| deadline <= now) {
                return;
            }
            match until_next(deadline, now) {
                None => thread::park(),
                Some(left) => thread::park_timeout(left),
            }
            local::process();
        }
    }

    fn poll_until_woken(&self, turn: &mut crate::reactor::Turn<'_>, deadline: Option<Instant>) -> Polled {
        let state = &*self.state;
        let start = Instant::now();
        // For all of it, not only for the rounds: the timers fire in it too.
        let _polling = Polling::start(&state.reactor);
        loop {
            // Nobody but the reactor's own thread may wait then: it wants to end.
            if state.reactor.is_stopped() {
                return Polled::NotMine;
            }
            let now = Instant::now();
            let out_of_time = deadline.is_some_and(|deadline| deadline <= now);
            {
                state.polls.store(true, Ordering::SeqCst);
                // Who woke it before that has not notified the poller.
                if !state.woken.load(Ordering::SeqCst) {
                    // As in `poll`. An error that stays ends the turn (`HOGGING`), and `run` goes on.
                    let _ = turn.react(until_next(deadline, now));
                }
                state.polls.store(false, Ordering::SeqCst);
            }
            local::process();
            if state.take_woken() || out_of_time {
                return Polled::Done;
            }
            if start.elapsed() > HOGGING {
                return Polled::Hogged;
            }
        }
    }
}

/// How long the thread may wait: until `deadline` or its own first timer.
fn until_next(deadline: Option<Instant>, now: Instant) -> Option<Duration> {
    let next = [deadline, local::next_wake()].into_iter().flatten().min();
    next.map(|next| next.saturating_duration_since(now))
}

/// How a thread's turn at polling ended.
enum Polled {
    /// Woken, or out of time.
    Done,
    /// It handled the events of others for long enough.
    Hogged,
    /// Another thread polls, or the reactor is stopped.
    NotMine,
}

impl Drop for Parker {
    fn drop(&mut self) {
        let reactor = &self.state.reactor;
        reactor.parkers.fetch_sub(1, Ordering::SeqCst);
        // It may have been the one that polled.
        reactor.helper.call();
    }
}
