//! Where pollers cannot watch each other (Windows): a sentry.
//!
//! One sleeping thread at a time is the sentry. While another reactor's thread is busy it sleeps for a millisecond at most instead of
//! for ever, and when it wakes after that time it handles, on its own thread, what the busy reactors have: those whose round counter
//! has not moved since it last looked, which is smol's own test for "nobody polls". When every thread sleeps nobody ticks, and when
//! all are busy each looks for itself between tasks.
//!
//! A sentry that sleeps without a limit has to hear that a thread became busy, and if the sentry itself is the one that got up, another
//! sleeper has to take its post. The thread that becomes busy wakes it: one wake-up across threads when work begins while nobody
//! ticks, which the nested pollers of the other systems do not need.

use std::io;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::time::{Duration, Instant};

use polling::Poller;

use crate::reactor::{Reactor, Turn};

/// How long the sentry sleeps at most while another reactor is busy.
const TICK: Duration = Duration::from_millis(1);

/// What the reactors of one runtime share.
#[derive(Debug)]
struct Guard {
    /// Which reactor's thread is the sentry, counted from 1; 0 if none.
    sentry: AtomicUsize,
    /// The sentry sleeps without a limit: whoever becomes busy wakes it.
    quiet: AtomicBool,
    /// The round of each reactor at the sentry's last look.
    seen: Box<[AtomicUsize]>,
}

/// What one reactor has to do with the watch.
#[derive(Debug)]
pub(crate) struct Watched {
    /// The thread of the reactor runs tasks.
    busy: AtomicBool,
    guard: Option<Arc<Guard>>,
}

/// For each of `pollers`, in their order.
pub(crate) fn watch(pollers: &[Arc<Poller>]) -> io::Result<Vec<Watched>> {
    if pollers.len() < 2 {
        return Ok(pollers.iter().map(|_| Watched::alone()).collect());
    }
    let guard =
        Guard { sentry: AtomicUsize::new(0), quiet: AtomicBool::new(false), seen: pollers.iter().map(|_| AtomicUsize::new(0)).collect() };
    let guard = Arc::new(guard);
    Ok(pollers.iter().map(|_| Watched { busy: AtomicBool::new(false), guard: Some(guard.clone()) }).collect())
}

impl Watched {
    /// For a reactor that nobody watches, whose thread watches nobody.
    pub(crate) fn alone() -> Self {
        Self { busy: AtomicBool::new(false), guard: None }
    }

    pub(crate) fn is_busy(&self) -> bool {
        self.busy.load(Ordering::SeqCst)
    }

    /// The sentry looks at the timers itself: nothing has to be told.
    pub(crate) fn watches_timers(&self) -> bool {
        false
    }

    /// Ends the wait of the reactor's thread.
    pub(crate) fn notify(&self, poller: &Poller) {
        let _ = poller.notify();
    }

    /// The thread of the reactor begins to run tasks.
    pub(crate) fn on_busy(&self, reactors: &[Arc<Reactor>], reactor: &Reactor) {
        let Some(guard) = &self.guard else { return };
        if self.is_busy() {
            return;
        }
        self.busy.store(true, Ordering::SeqCst);
        // After the flag: a thread that takes the post, or begins to sleep there without a limit, looks at the flags after it said so.
        match guard.sentry.load(Ordering::SeqCst).checked_sub(1) {
            // Nobody is on guard: a thread that sleeps takes the post when it is woken. One that is on its way to sleep does so itself.
            None => {
                if let Some(sleeper) = reactors.iter().find(|other| other.index != reactor.index && other.is_polling()) {
                    sleeper.wake();
                }
            }
            Some(sentry) => {
                if guard.quiet.load(Ordering::SeqCst)
                    && guard.quiet.swap(false, Ordering::SeqCst)
                    && let Some(sentry) = reactors.get(sentry)
                {
                    sentry.wake();
                }
            }
        }
    }

    /// The thread of the reactor is about to sleep.
    pub(crate) fn on_idle(&self, _: &Reactor) {
        self.busy.store(false, Ordering::SeqCst);
    }

    /// Nothing to arm again.
    pub(crate) fn after_look(&self, _: &Reactor) {}

    /// The sentry looks at the timers itself.
    pub(crate) fn has_a_new_timer(&self, _: &Reactor) {}

    /// The sleep of the reactor's thread, which has the turn.
    pub(crate) fn wait(&self, reactors: &[Arc<Reactor>], turn: &mut Turn<'_>, limit: Option<Duration>) {
        let me = turn.reactor().index;
        // One sleeper at a time.
        let on_guard =
            self.guard.as_ref().filter(|guard| guard.sentry.compare_exchange(0, me + 1, Ordering::SeqCst, Ordering::SeqCst).is_ok());
        let Some(guard) = on_guard else {
            let _ = turn.react(limit, true);
            return;
        };
        let others = || reactors.iter().filter(move |other| other.index != me && other.watched.is_busy());
        // Said first, then looked: a thread that becomes busy after the look sees it, and wakes this one.
        guard.quiet.store(true, Ordering::SeqCst);
        if others().next().is_none() {
            let _ = turn.react(limit, true);
        } else {
            guard.quiet.store(false, Ordering::SeqCst);
            let begun = Instant::now();
            let _ = turn.react(Some(limit.map_or(TICK, |limit| limit.min(TICK))), true);
            // Only after a whole tick: woken earlier, the thread has work of its own.
            if begun.elapsed() >= TICK {
                for other in others() {
                    // Unchanged since the last look: its thread has not polled meanwhile.
                    if guard.seen[other.index].load(Ordering::Relaxed) == other.ticker()
                        && let Some(mut turn) = other.try_lock()
                    {
                        let _ = turn.react(Some(Duration::ZERO), false);
                    }
                    guard.seen[other.index].store(other.ticker(), Ordering::Relaxed);
                }
            }
        }
        guard.quiet.store(false, Ordering::SeqCst);
        guard.sentry.store(0, Ordering::SeqCst);
    }

    /// Between two tasks of the reactor's thread: nothing, a busy thread is no sentry.
    pub(crate) fn look(&self, _: &[Arc<Reactor>], _: Option<Turn<'_>>) {}
}

/// No timer of the kernel's is needed: the sentry looks at the timers of a busy reactor with its events.
#[derive(Debug, Default)]
pub(crate) struct KernelTimer;

impl KernelTimer {
    pub(crate) fn at(&self) -> Option<Instant> {
        None
    }

    pub(crate) fn set(&mut self, _: &Poller, _: usize, _: usize, _: Option<Instant>) {}

    pub(crate) fn fired(&mut self) {}
}
