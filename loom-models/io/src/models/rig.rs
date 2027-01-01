//! What every model needs.

use std::future::Future;
use std::io;
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering::SeqCst};
use std::task::{Context, Poll, Wake, Waker};
use std::time::Duration;

use crate::poller::Os;
use crate::reactor::Reactor;
use crate::source::{Ready, Source};

/// Runs `model` once for each order, with at most `preemptions` switches that a thread did not ask for (`None`: every order). Fails if there
/// was one order only: then nothing raced.
pub(super) fn check(preemptions: Option<usize>, model: impl Fn() + Send + Sync + 'static) {
    let runs = Arc::new(AtomicUsize::new(0));
    let mut builder = loom::model::Builder::new();
    // Whatever the environment says: a run that these cut short would pass.
    builder.max_permutations = None;
    builder.max_duration = None;
    builder.checkpoint_file = None;
    builder.preemption_bound = preemptions;
    builder.check({
        let runs = runs.clone();
        move || {
            runs.fetch_add(1, SeqCst);
            model();
        }
    });
    let runs = runs.load(SeqCst);
    println!("{runs} orders");
    assert!(runs > 1, "the model had one order only");
}

/// The object that the models watch.
pub(super) const OBJECT: i32 = 3;

/// Counts how often it is woken.
#[derive(Default)]
pub(super) struct Awaiter(AtomicUsize);

impl Wake for Awaiter {
    fn wake(self: Arc<Self>) {
        self.0.fetch_add(1, SeqCst);
    }
}

impl Awaiter {
    pub(super) fn wakes(&self) -> usize {
        self.0.load(SeqCst)
    }
}

/// A reactor with one source, and the system under it.
pub(super) struct Rig {
    pub(super) reactor: Arc<Reactor>,
    pub(super) os: Arc<Os>,
    pub(super) source: Arc<Source>,
    pub(super) awaiter: Arc<Awaiter>,
}

impl Rig {
    pub(super) fn new() -> Arc<Self> {
        let reactor = Reactor::new().unwrap();
        let os = reactor.poller.os();
        // SAFETY: the poller of the models touches no object.
        let source = reactor.insert_io(|key| unsafe { Source::new(OBJECT, key) }).unwrap();
        Arc::new(Self { reactor, os, source, awaiter: Arc::default() })
    }

    pub(super) fn ready(&self, direction: usize) -> Ready {
        Ready::new(self.reactor.clone(), self.source.clone(), direction)
    }

    pub(super) fn poll(&self, ready: &mut Ready) -> Poll<io::Result<()>> {
        Pin::new(ready).poll(&mut Context::from_waker(&Waker::from(self.awaiter.clone())))
    }

    /// One round of polling that does not wait, if no other thread polls.
    pub(super) fn react(&self) {
        if let Some(mut turn) = self.reactor.try_lock() {
            turn.react(Some(Duration::ZERO)).unwrap();
        }
    }

    /// Polls `wait` until it is ready, with a round of the reactor after each time that it is not. A waiter does not believe an event of a
    /// round that had begun when it came (`source.rs`): it asks again, and the next round tells it. It must have been woken before each poll
    /// but the first, and two more rounds are enough.
    pub(super) fn until_ready<T>(&self, mut wait: impl FnMut() -> Poll<T>) -> T {
        for round in 0..3 {
            if let Poll::Ready(output) = wait() {
                return output;
            }
            let wakes = self.awaiter.wakes();
            self.react();
            assert!(self.awaiter.wakes() > wakes, "round {round} wakes the waiter");
        }
        panic!("not ready after three rounds");
    }

    /// The end of a model, once its futures are gone: no waker of the awaiter is left anywhere.
    pub(super) fn end(self: Arc<Self>) {
        assert_eq!(Arc::strong_count(&self.awaiter), 1, "no waker of the awaiter is left");
        self.reactor.remove_io(&self.source);
        assert_eq!(self.os.watched(), 0, "the source left the poller");
    }
}
