//! epoll and kqueue: a poller has a descriptor, which is readable in another poller while it has events.
//!
//! # When a reactor is watched
//!
//! Not as soon as its thread runs a task: a task mostly returns within microseconds, and the thread is back at its poller before
//! another thread could even wake. Watching from the first moment was measured: with 64 connections each event of a busy thread woke
//! the watcher too, and a round trip took 7.8 µs instead of 5.4; with one connection the two system calls to arm and disarm made it
//! 15 µs instead of 12.5.
//!
//! So a thread that begins to run tasks only makes sure that a timer of the kernel's, in the poller of the thread that watches it,
//! runs out [`GRACE`] from now at the latest: the dead man's switch ([`Watched::on_busy`]). A thread that keeps coming back to its
//! poller pushes it out again and again, two system calls in half of that time, and it never fires. If the thread stays away, in
//! one long poll or in many tasks, it fires: the watcher wakes, handles what the reactor has on its own thread, and from then on
//! watches the reactor's poller itself, armed one-shot, and the reactor's first timer, which is set in the kernel for that
//! ([`KernelTimer`]). It arms both again after each look, under the reactor's turn and only while the reactor is busy; the owner takes
//! them back under the turn before it sleeps ([`Watched::on_idle`]). So nothing is armed for a reactor whose thread sleeps in its
//! poller, where each event would wake two threads, and nothing ticks while the watcher is free.
//!
//! The switch is not taken back each time the thread sleeps, or a thread that wakes often would pay two system calls each time. A
//! thread whose sleeps are short leaves it, and sets a second timer with it, in its own poller, a little earlier: the reaper. If the
//! next sleep turns out long, the reaper wakes the thread itself, once; it takes the switch back and sleeps on. So the watcher is not
//! woken for a thread that only sleeps. A thread that came from a long sleep sets no reaper, and takes the switch back when it sleeps.
//! The reaper is the reactor's own timer of the kernel's, which stands for the first timer once the reactor is watched: never both.
//!
//! # Doors
//!
//! Pollers may not watch each other in a circle (epoll refuses it), so a thread that watches a poller cannot sleep in its own
//! reactor's poller meanwhile: that one is watched too. It sleeps at a [`Door`], a poller that holds nothing but other pollers: its
//! own reactor's, always, and the one it watches. But only while it watches it: a wait at the door costs a second system call for
//! each event of its own. The switches are timers, not pollers, so they are in the watcher's own poller, and it sleeps there like
//! every other thread until one runs out.
//!
//! # Who watches whom
//!
//! Each reactor is watched by the thread of the next one, the last by the first: the scheduler wakes the workers with the lowest
//! number first, so the next one is the more likely to sleep.
//!
//! The watcher may be busy itself, or held by a poll that blocks. It is not at its door then, so whenever it gets busy, or looks at
//! the reactor between two tasks, it sets that reactor's switch again, in its own poller: the invariant is that a watched reactor's
//! watcher sleeps at its door, or the reactor's switch is set. If the watcher does not come back, its own switch runs out, its
//! reactor is watched by the next thread, and that one finds, in the watcher's poller, the switch the watcher was to hear. It is
//! not that reactor's watcher, so it only handles what the reactor has, once, on its own thread, and sets the switch anew, a tick
//! of [`GRACE`] for as long as that lasts; and so on down the ring. So as long as one worker sleeps, every reactor is looked at,
//! however many threads are held.

use std::io;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use polling::{Event, Events, PollMode, Poller};

use crate::lock;
use crate::reactor::{Reactor, SWITCH_KEY, Turn};
use crate::sys::Peek;

pub(crate) use timer::KernelTimer;

/// How long a thread may run tasks before another one looks at its reactor.
const GRACE: Duration = Duration::from_micros(500);

/// The key of a door's own reactor. Those it watches have their index.
const OWN: usize = usize::MAX - 1;

/// Where a thread sleeps while it watches the pollers of other reactors.
#[derive(Debug)]
pub(crate) struct Door {
    poller: Poller,
    /// Says whether the door has events, where asking the door itself is slow. Declared after it: it watches it.
    peek: Peek,
    /// Of the thread that sleeps here.
    events: Mutex<Events>,
    /// How many pollers are watched here now.
    armed: AtomicUsize,
}

/// What one reactor has to do with the watch.
#[derive(Debug)]
pub(crate) struct Watched {
    /// The thread of the reactor runs tasks. Written by that thread; who watches reads it.
    busy: AtomicBool,
    /// The switch ran out while the thread was busy: the reactor's poller and first timer are watched. Changed under the turn.
    armed: AtomicBool,
    /// Where the thread of this reactor sleeps while it watches a poller, if it ever does.
    door: Option<Arc<Door>>,
    /// Who watches this reactor.
    watcher: Option<Watcher>,
    switch: Mutex<Switch>,
}

/// The thread that watches a reactor.
#[derive(Debug)]
struct Watcher {
    /// Of its reactor: the switch is there.
    poller: Arc<Poller>,
    door: Arc<Door>,
}

/// The dead man's switch of one reactor: a timer in the watcher's poller.
#[derive(Debug, Default)]
struct Switch {
    timer: KernelTimer,
    /// When the reaper fires, if one was set with the switch.
    reaper: Option<Instant>,
    /// When the thread last went to sleep after it was busy.
    idle_since: Option<Instant>,
    /// The thread's last sleep was long: it takes the switch back when it sleeps again, instead of leaving that to the reaper.
    rare: bool,
}

/// For each of `pollers`, in their order.
pub(crate) fn watch(pollers: &[Arc<Poller>]) -> io::Result<Vec<Watched>> {
    let count = pollers.len();
    if count < 2 {
        return Ok(pollers.iter().map(|_| Watched::alone()).collect());
    }
    // The door of each thread: its own poller, and that of the reactor before its own, which it watches.
    let door = |own: usize| -> io::Result<Arc<Door>> {
        let (poller, watched) = (Poller::new()?, (own + count - 1) % count);
        // SAFETY: the pollers and the door live in one `Reactors`; a poller that is closed leaves the door by that, and nobody sleeps at
        // the door after the reactors are gone.
        unsafe {
            poller.add_with_mode(&*pollers[own], Event::readable(OWN), PollMode::Level)?;
            poller.add(&*pollers[watched], Event::none(watched))?;
        }
        Ok(Arc::new(Door { peek: Peek::new(&poller)?, poller, events: Mutex::new(Events::new()), armed: AtomicUsize::new(0) }))
    };
    let doors = (0..count).map(door).collect::<io::Result<Vec<_>>>()?;
    let watched = (0..count).map(|index| {
        let watcher = (index + 1) % count;
        Watched {
            door: Some(doors[index].clone()),
            watcher: Some(Watcher { poller: pollers[watcher].clone(), door: doors[watcher].clone() }),
            ..Watched::alone()
        }
    });
    Ok(watched.collect())
}

impl Watcher {
    /// Sets the switch of `reactor` to `at`, or takes it back.
    fn set(&self, switch: &mut Switch, reactor: &Reactor, at: Option<Instant>) {
        switch.timer.set(&self.poller, 1 + reactor.index, SWITCH_KEY - reactor.index, at);
    }
}

impl Watched {
    /// For a reactor that nobody watches, whose thread watches nobody.
    pub(crate) fn alone() -> Self {
        Self { busy: AtomicBool::new(false), armed: AtomicBool::new(false), door: None, watcher: None, switch: Mutex::default() }
    }

    pub(crate) fn is_busy(&self) -> bool {
        self.busy.load(Ordering::SeqCst)
    }

    /// Whether a timer that another thread sets has to be told to whoever watches: the reactor's own thread does not look.
    pub(crate) fn watches_timers(&self) -> bool {
        self.is_busy() && self.armed.load(Ordering::SeqCst)
    }

    /// The door, while the thread of this reactor has to sleep there.
    fn open_door(&self) -> Option<&Door> {
        self.door.as_deref().filter(|door| door.armed.load(Ordering::SeqCst) > 0)
    }

    /// Ends the wait of the reactor's thread. At the door too: it is on its way there, or about to be.
    pub(crate) fn notify(&self, poller: &Poller) {
        let _ = poller.notify();
        if let Some(door) = self.open_door() {
            let _ = door.poller.notify();
        }
    }

    /// The thread of `reactor` begins to run tasks.
    pub(crate) fn on_busy(&self, reactors: &[Arc<Reactor>], reactor: &Reactor) {
        let Some(watcher) = &self.watcher else { return };
        if self.is_busy() {
            return;
        }
        let now = Instant::now();
        let mut switch = lock(&self.switch);
        // As long as the reaper is away at the least: it would fire in a sleep like that.
        switch.rare = switch.idle_since.is_none_or(|since| now.saturating_duration_since(since) >= GRACE / 4);
        self.busy.store(true, Ordering::SeqCst);
        // Pushed out only once half of it is used up: a thread that sleeps and wakes all the time calls the system in half of that
        // time, not each time. So it runs out between half of that time and all of it after the thread got busy.
        if switch.timer.at().is_none_or(|at| at < now + GRACE / 2) {
            watcher.set(&mut switch, reactor, Some(now + GRACE));
            if !switch.rare {
                switch.reaper = Some(now + GRACE * 3 / 4);
                reactor.set_kernel_timer(switch.reaper);
            }
        }
        drop(switch);
        // The poller this thread watches is heard at its door, where it is not while it runs tasks.
        if self.open_door().is_some() {
            Self::come_back(&reactors[(reactor.index + reactors.len() - 1) % reactors.len()]);
        }
    }

    /// A timer was set in `reactor`, which is watched, by its own busy thread. The thread would tell the kernel of every timer of
    /// every poll, so it sets the switch instead, if it is not set: whoever watches looks again within [`GRACE`], and finds the timer.
    pub(crate) fn has_a_new_timer(&self, reactor: &Reactor) {
        Self::come_back(reactor);
    }

    /// Sets the switch of `other`, whose thread is busy, if it is not set: so that somebody looks at that reactor again in a while.
    /// Its watcher at its next look between two tasks, or, if the watcher does not look either, whoever watches the watcher, in
    /// whose poller the switch is.
    fn come_back(other: &Reactor) {
        if let Some(watcher) = &other.watched.watcher {
            let mut switch = lock(&other.watched.switch);
            // Under the lock of the switch its thread says that it is busy, and takes the switch back.
            if other.watched.is_busy() && switch.timer.at().is_none() {
                watcher.set(&mut switch, other, Some(Instant::now() + GRACE));
            }
        }
    }

    /// The thread of `reactor` is about to sleep, and has the turn.
    pub(crate) fn on_idle(&self, reactor: &Reactor) {
        let Some(watcher) = &self.watcher else { return };
        let mut switch = lock(&self.switch);
        let now = Instant::now();
        if self.busy.swap(false, Ordering::SeqCst) {
            switch.idle_since = Some(now);
            // With the turn: whoever watches arms under it, and only for a busy reactor.
            if self.armed.swap(false, Ordering::SeqCst) {
                let _ = watcher.door.poller.modify(&*reactor.poller, Event::none(reactor.index));
                watcher.door.armed.fetch_sub(1, Ordering::SeqCst);
                // It stood for the first timer.
                switch.reaper = None;
                reactor.set_kernel_timer(None);
            }
        }
        if switch.timer.at().is_none() {
            return;
        }
        let reaper_is_set = switch.reaper.is_some_and(|at| at > now);
        // With a reaper the switch stays: the next event is likely to come before either runs out, and the thread pushes them out
        // then. Else the reaper has woken the thread for this.
        if switch.rare || !reaper_is_set {
            watcher.set(&mut switch, reactor, None);
            if reaper_is_set {
                reactor.set_kernel_timer(None);
            }
            switch.reaper = None;
        }
    }

    /// After a look at `reactor` without waiting, under its turn, by its own thread or by the one that watches: a poller that is
    /// watched reports once, so it is armed again, and so is the kernel's timer, for the first timer that is left.
    pub(crate) fn after_look(&self, reactor: &Reactor) {
        if let Some(watcher) = &self.watcher
            && self.watches_timers()
        {
            let _ = watcher.door.poller.modify(&*reactor.poller, Event::readable(reactor.index));
            reactor.watch_timers();
        }
    }

    /// Handles what is there for `other`, whose thread is busy, on the calling thread, and the switches found by that. Not if that
    /// thread has the turn: then it is looking itself, or about to sleep there. `arm`: its switch ran out and this is the thread that
    /// watches it, so its poller is watched from now on. Whether it was handled.
    fn serve(reactors: &[Arc<Reactor>], other: &Reactor, arm: bool) -> bool {
        let Some(mut turn) = other.try_lock() else { return false };
        if !other.watched.is_busy() {
            return false;
        }
        let _ = turn.react(Some(Duration::ZERO), false);
        if arm
            && let Some(watcher) = &other.watched.watcher
            && !other.watched.armed.swap(true, Ordering::SeqCst)
        {
            watcher.door.armed.fetch_add(1, Ordering::SeqCst);
        }
        other.watched.after_look(other);
        let switches = turn.take_switches();
        drop(turn);
        // Those of the reactors that `other`'s thread watches: this thread is not their watcher.
        Self::switches_ran_out(reactors, switches, false);
        true
    }

    /// Looks at `other`, whose switch ran out or whose poller reported. `watcher`: this is the thread that watches it. A watched
    /// reactor is heard of in one of two ways, and one of them always holds: its watcher sleeps at its door, or its switch is set.
    fn tend(reactors: &[Arc<Reactor>], other: &Reactor, watcher: bool) {
        let watched = Self::serve(reactors, other, watcher) && watcher;
        // The watcher goes on to sleep at its door, unless it is between two tasks.
        let at_door = watched && !reactors[(other.index + 1) % reactors.len()].watched.is_busy();
        if !at_door {
            Self::come_back(other);
        }
    }

    /// The switches of these reactors ran out. `watcher`: found by the thread that watches them.
    fn switches_ran_out(reactors: &[Arc<Reactor>], switches: Vec<usize>, watcher: bool) {
        for other in switches.into_iter().filter_map(|index| reactors.get(index)) {
            lock(&other.watched.switch).timer.fired();
            Self::tend(reactors, other, watcher);
        }
    }

    /// The sleep of the reactor's thread, which has the turn: in its poller, or at its door while it watches a poller.
    pub(crate) fn wait(&self, reactors: &[Arc<Reactor>], turn: &mut Turn<'_>, limit: Option<Duration>) {
        match self.open_door() {
            None => drop(turn.react(limit, true)),
            Some(door) => {
                let reactor = turn.reactor();
                let timeout = turn.fire_timers(limit);
                if timeout.is_some_and(|timeout| timeout.is_zero()) {
                    // Some were due, or there is no time to wait.
                    reactor.left_poller();
                    return;
                }
                let mut events = lock(&door.events);
                events.clear();
                let waited = door.poller.wait(&mut events, timeout);
                reactor.left_poller();
                let mut own = false;
                for event in events.iter() {
                    match reactors.get(event.key) {
                        Some(other) => Self::tend(reactors, other, true),
                        None => own = true,
                    }
                }
                drop(events);
                if own {
                    let _ = turn.react(Some(Duration::ZERO), false);
                } else if timeout.is_some() {
                    turn.fire_timers(None);
                }
                if waited.is_err() {
                    // As in a round: an error that stays must not take a whole CPU.
                    std::thread::sleep(Duration::from_millis(1));
                }
            }
        }
        Self::switches_ran_out(reactors, turn.take_switches(), true);
    }

    /// Between two tasks of the reactor's thread, after it looked at its own reactor with `turn`: the switches it found, and what
    /// the pollers it watches have.
    pub(crate) fn look(&self, reactors: &[Arc<Reactor>], turn: Option<Turn<'_>>) {
        let switches = turn.map(|mut turn| turn.take_switches()).unwrap_or_default();
        Self::switches_ran_out(reactors, switches, true);
        let Some(door) = self.open_door() else { return };
        if !door.peek.has_events() {
            return;
        }
        let mut events = lock(&door.events);
        events.clear();
        let _ = door.poller.wait(&mut events, Some(Duration::ZERO));
        // Its own reactor it has just looked at.
        for other in events.iter().filter_map(|event| reactors.get(event.key)) {
            Self::tend(reactors, other, true);
        }
    }
}

#[cfg(not(any(target_os = "linux", target_os = "android")))]
mod timer {
    use std::time::{Duration, Instant};

    use polling::Poller;

    /// A timer of kqueue's, one-shot, in a poller.
    #[derive(Debug, Default)]
    pub(crate) struct KernelTimer {
        /// The poller knows the filter. Only where `polling` sets it.
        #[cfg_attr(target_vendor = "apple", allow(dead_code, reason = "set without `polling` there"))]
        added: bool,
        /// When it fires, if it is set.
        at: Option<Instant>,
    }

    impl KernelTimer {
        /// When it fires, if it is set.
        pub(crate) fn at(&self) -> Option<Instant> {
            self.at
        }

        /// Sets it to `at`, or takes it out. It is number `id` of `poller`, always the same one, and reported with `key`.
        pub(crate) fn set(&mut self, poller: &Poller, id: usize, key: usize, at: Option<Instant>) {
            if self.at == at {
                return;
            }
            // Counted from now, a moment before the call: never early.
            self.change(poller, id, key, at.map(|at| at.saturating_duration_since(Instant::now())));
            self.at = at;
        }

        #[cfg(target_vendor = "apple")]
        fn change(&mut self, poller: &Poller, id: usize, key: usize, time: Option<Duration>) {
            crate::sys::set_timer(poller, id, key, time);
        }

        #[cfg(not(target_vendor = "apple"))]
        fn change(&mut self, poller: &Poller, id: usize, key: usize, time: Option<Duration>) {
            use polling::PollMode;
            use polling::os::kqueue::{PollerKqueueExt, Timer};
            match time {
                Some(time) => {
                    // In whole milliseconds, rounded up: rustix 1.1.7 counts a time without whole milliseconds in its last second
                    // in seconds, which would fire early, and some of these systems count in milliseconds anyway.
                    let millis = u64::try_from(time.as_micros().div_ceil(1000)).unwrap_or(u64::MAX).max(1);
                    let timer = Timer { id, timeout: Duration::from_millis(millis) };
                    let set = if self.added {
                        poller.modify_filter(timer, key, PollMode::Oneshot)
                    } else {
                        poller.add_filter(timer, key, PollMode::Oneshot)
                    };
                    self.added |= set.is_ok();
                }
                None if self.added => {
                    let _ = poller.delete_filter(Timer { id, timeout: Duration::ZERO });
                    self.added = false;
                }
                None => {}
            }
        }

        /// The poller reported it: it is gone.
        pub(crate) fn fired(&mut self) {
            self.at = None;
        }
    }
}

#[cfg(any(target_os = "linux", target_os = "android"))]
mod timer {
    use std::os::fd::OwnedFd;
    use std::time::{Duration, Instant};

    use polling::{Event, PollMode, Poller};
    use rustix::time::{Itimerspec, TimerfdClockId, TimerfdFlags, TimerfdTimerFlags, Timespec, timerfd_create, timerfd_settime};

    /// A timerfd in a poller, readable from the time it is set to until it is set anew.
    #[derive(Debug, Default)]
    pub(crate) struct KernelTimer {
        /// Made at its first use.
        fd: Option<OwnedFd>,
        /// When it fires, if it is set.
        at: Option<Instant>,
    }

    impl KernelTimer {
        /// When it fires, if it is set.
        pub(crate) fn at(&self) -> Option<Instant> {
            self.at
        }

        /// Sets it to `at`, or stops it. It is in `poller`, always the same one, and reported with `key`.
        pub(crate) fn set(&mut self, poller: &Poller, _id: usize, key: usize, at: Option<Instant>) {
            if self.at == at {
                return;
            }
            if self.fd.is_none() && at.is_some() {
                let Ok(fd) = timerfd_create(TimerfdClockId::Monotonic, TimerfdFlags::NONBLOCK | TimerfdFlags::CLOEXEC) else { return };
                // SAFETY: the descriptor is open, and a poller forgets one that is closed. It is closed with the reactor it belongs
                // to, and the poller lives in the same `Reactors`.
                if unsafe { poller.add_with_mode(&fd, Event::readable(key), PollMode::Level) }.is_err() {
                    return;
                }
                self.fd = Some(fd);
            }
            // Counted from now, a moment before the call: never early. Zero would stop it.
            let time = at.map_or(Duration::ZERO, |at| at.saturating_duration_since(Instant::now()).max(Duration::from_nanos(1)));
            self.arm(time);
            self.at = at;
        }

        fn arm(&self, time: Duration) {
            let (Some(fd), Ok(it_value)) = (&self.fd, Timespec::try_from(time)) else { return };
            let _ = timerfd_settime(fd, TimerfdTimerFlags::empty(), &Itimerspec { it_interval: Timespec::default(), it_value });
        }

        /// The poller reported it: stopped, it is not readable any more.
        pub(crate) fn fired(&mut self) {
            self.arm(Duration::ZERO);
            self.at = None;
        }
    }
}
