//! Signals reach every listener. A process of its own, and one test: signals are for the whole process.
#![cfg(unix)]
#![allow(clippy::expect_used, reason = "in a test, a missing value is the failure")]

use std::pin::Pin;
use std::process::Command;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::task::{Context, Poll, Wake, Waker};
use std::thread;
use std::time::{Duration, Instant};

use adaptif_gatotkaca_runtime::signals::Signal;
use adaptif_gatotkaca_snap_io::{Reactors, SignalListener};

struct Unpark(thread::Thread, AtomicBool);

impl Wake for Unpark {
    fn wake(self: Arc<Self>) {
        self.1.store(true, Ordering::Release);
        self.0.unpark();
    }
}

fn recv(listener: &mut SignalListener, limit: Duration) -> Option<bool> {
    let woken = Arc::new(Unpark(thread::current(), AtomicBool::new(false)));
    let waker = Waker::from(woken.clone());
    let end = Instant::now() + limit;
    loop {
        if let Poll::Ready(came) = Pin::new(&mut *listener).poll_recv(&mut Context::from_waker(&waker)) {
            return Some(came);
        }
        let left = end.saturating_duration_since(Instant::now());
        if left.is_zero() {
            return None;
        }
        // The poll may have used up the token of a wake-up: see `tests/reactor/net.rs`.
        if !woken.1.swap(false, Ordering::AcqRel) {
            thread::park_timeout(left);
        }
    }
}

fn raise(name: &str) {
    let status = Command::new("kill").args(["-s", name, &std::process::id().to_string()]).status();
    assert!(status.expect("kill runs").success());
}

/// The reactors of one runtime, two of them, with a thread in each that sleeps there until they are stopped.
struct Running(Arc<Reactors>, Vec<thread::JoinHandle<()>>);

fn running() -> (Arc<Reactors>, Running) {
    let reactors = Reactors::new(2).expect("pollers");
    let threads = (0..2).map(|index| {
        let reactors = reactors.clone();
        thread::spawn(move || {
            reactors.enter(index);
            while !reactors.is_stopped() {
                reactors.sleep(index, None);
            }
        })
    });
    let threads = threads.collect();
    (reactors.clone(), Running(reactors, threads))
}

impl Running {
    /// Stops the reactors and lets their threads end.
    fn stop(self) {
        self.0.stop();
        (0..2).for_each(|index| self.0.wake(index));
        self.1.into_iter().for_each(|thread| thread.join().expect("no panic"));
    }
}

const SOON: Duration = Duration::from_secs(20);
const WHILE: Duration = Duration::from_millis(50);

#[test]
fn signals_reach_every_listener_of_every_reactor() {
    let (first, first_run) = running();
    let (second, second_run) = running();
    let mut hangups = SignalListener::new(&first, Signal::Hangup).expect("listens");
    let mut others = SignalListener::new(&first, Signal::Hangup).expect("listens");
    let mut elsewhere = SignalListener::new(&second, Signal::Hangup).expect("listens");
    let mut terminate = SignalListener::new(&second, Signal::Terminate).expect("listens");
    assert_eq!(recv(&mut hangups, WHILE), None);
    for _ in 0..3 {
        raise("HUP");
        assert_eq!(recv(&mut hangups, SOON), Some(true));
        assert_eq!(recv(&mut others, SOON), Some(true));
        assert_eq!(recv(&mut elsewhere, SOON), Some(true));
    }
    assert_eq!(recv(&mut hangups, WHILE), None);
    assert_eq!(recv(&mut terminate, WHILE), None);
    raise("TERM");
    assert_eq!(recv(&mut terminate, SOON), Some(true));
    assert_eq!(recv(&mut hangups, WHILE), None);

    // Before anybody looks, several count as one or more, never as none. Later listeners do not hear of earlier signals.
    (0..5).for_each(|_| raise("HUP"));
    assert_eq!(recv(&mut others, SOON), Some(true));
    thread::sleep(WHILE);
    let mut late = SignalListener::new(&first, Signal::Hangup).expect("listens");
    assert_eq!(recv(&mut late, WHILE), None);

    // A stopped reactor tells its listeners, and its place goes to the next one.
    first_run.stop();
    while recv(&mut hangups, SOON) == Some(true) {}
    assert_eq!(recv(&mut hangups, SOON), Some(false));
    drop((hangups, others, late, first));
    for _ in 0..70 {
        let (reactor, run) = running();
        let mut listener = SignalListener::new(&reactor, Signal::Hangup).expect("a free place");
        assert_eq!(recv(&mut listener, Duration::ZERO), None);
        run.stop();
    }
    raise("HUP");
    assert_eq!(recv(&mut elsewhere, SOON), Some(true));
    drop(second);
    second_run.stop();
}
