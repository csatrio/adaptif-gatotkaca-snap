//! Who polls the reactor (`PARITY.md`, T1 and T5).
#![allow(clippy::unwrap_used, clippy::expect_used, reason = "in a test, a missing value is the failure")]

use std::future::Future;
use std::net::UdpSocket;
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering::SeqCst};
use std::sync::mpsc::channel;
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll, Wake, Waker};
use std::thread::{self, ThreadId};
use std::time::{Duration, Instant};

use gatotkaca_snap_core::timer::shared::contracts::Timers;
use gatotkaca_snap_core::timer::shared::{Timer, TimerHandle};
use gatotkaca_snap_core::timer::{GlobalTimer, TimerThread, local};
use gatotkaca_snap_core::{Async, Parker, Reactor};

/// The longest a test waits. Only a failure takes it.
const PATIENCE: Duration = Duration::from_secs(20);

fn running() -> (Arc<Reactor>, thread::JoinHandle<()>) {
    let reactor = Reactor::new().expect("a poller");
    let run = reactor.clone();
    (reactor, thread::spawn(move || run.run()))
}

fn eventually(what: &str, mut holds: impl FnMut() -> bool) {
    let start = Instant::now();
    while !holds() {
        assert!(start.elapsed() < PATIENCE, "not in time: {what}");
        thread::sleep(Duration::from_micros(200));
    }
}

/// Remembers which thread woke it, and wakes another waker.
struct WokenOn(Mutex<Option<ThreadId>>, Option<Waker>);

impl WokenOn {
    fn new(then: Option<&Waker>) -> Arc<Self> {
        Arc::new(Self(Mutex::new(None), then.cloned()))
    }

    fn thread(&self) -> Option<ThreadId> {
        *self.0.lock().unwrap()
    }
}

impl Wake for WokenOn {
    fn wake(self: Arc<Self>) {
        *self.0.lock().unwrap() = Some(thread::current().id());
        if let Some(then) = &self.1 {
            then.wake_by_ref();
        }
    }
}

/// A thread that has ended: a timer that gets there and not to the thread that polls it is an error.
fn nobody() -> GlobalTimer {
    TimerThread::start("nobody").expect("a thread").timers().clone()
}

/// A timer that `waker` waits for, of the thread that calls this.
fn local_timer(nobody: &GlobalTimer, when: Instant, waker: &Waker) -> Pin<Box<Timer<TimerHandle>>> {
    let mut timer = Box::pin(nobody.timer(when.into()));
    nobody.settle(timer.as_mut());
    if let Poll::Ready(fired) = timer.as_mut().poll(&mut Context::from_waker(waker)) {
        fired.expect("it is local");
        // The time had passed already.
        waker.wake_by_ref();
    } else {
        assert!(local::next_wake().is_some(), "it is not local");
    }
    timer
}

/// Nobody is in `Reactor::run`: only the waiting thread itself can fire the timer.
#[test]
fn a_waiting_thread_fires_its_timers_itself() {
    let reactor = Reactor::new().expect("a poller");
    let parker = Parker::new(&reactor);
    let woken = WokenOn::new(Some(parker.waker()));
    // Soon: after a while it would leave the polling to the reactor's own thread, which is missing.
    let when = Instant::now() + Duration::from_micros(300);
    let _timer = local_timer(&nobody(), when, &Waker::from(woken.clone()));
    parker.park(Some(Instant::now() + PATIENCE));
    assert!(Instant::now() >= when);
    assert_eq!(woken.thread(), Some(thread::current().id()));
}

#[test]
fn a_wake_up_ends_the_wait_wherever_the_thread_waits() {
    let (reactor, run) = running();
    let parker = Parker::new(&reactor);
    // It was woken before: no wait.
    parker.waker().wake_by_ref();
    parker.park(None);
    let begun = Instant::now();
    parker.park(Some(begun + Duration::from_millis(5)));
    assert!(begun.elapsed() >= Duration::from_millis(5), "that wake-up was used up");
    // At once it finds the thread polling, later asleep, with every time between.
    for pause in (0..200).map(|step| Duration::from_micros(5 * step)) {
        let waker = parker.waker().clone();
        let waking = thread::spawn(move || {
            thread::sleep(pause);
            waker.wake();
        });
        let start = Instant::now();
        parker.park(Some(start + PATIENCE));
        assert!(start.elapsed() < PATIENCE, "the wake-up was lost");
        waking.join().unwrap();
    }
    reactor.stop();
    run.join().unwrap();
}

/// The thread that polled computes, and others sleep: the reactor's own thread has to notice.
#[test]
fn the_thread_of_the_reactor_steps_in_when_the_others_are_busy() {
    let (reactor, run) = running();
    let parker = Parker::new(&reactor);
    for _ in 0..20 {
        parker.park(Some(Instant::now() + Duration::from_micros(200)));
        let woken = WokenOn::new(None);
        let (receiver, sender) = (UdpSocket::bind("127.0.0.1:0").unwrap(), UdpSocket::bind("127.0.0.1:0").unwrap());
        let receiver = Async::new(&reactor, receiver).unwrap();
        assert!(receiver.poll_readable(&mut Context::from_waker(&Waker::from(woken.clone()))).is_pending());
        sender.send_to(b"now", receiver.get_ref().local_addr().unwrap()).unwrap();
        eventually("the event is seen without this thread", || woken.thread().is_some());
        assert_eq!(woken.thread(), Some(run.thread().id()));
    }
    reactor.stop();
    run.join().unwrap();
}

/// `stop` has one notification to give, and it may reach a thread that polls for itself.
#[test]
fn the_reactor_stops_while_other_threads_poll_it() {
    for round in 0..100 {
        let (reactor, run) = running();
        let (parked, is_parked) = channel();
        let left = Arc::new(AtomicBool::new(false));
        let waiting: Vec<_> = (0..3)
            .map(|_| {
                let (reactor, parked, left) = (reactor.clone(), parked.clone(), left.clone());
                thread::spawn(move || {
                    let parker = Parker::new(&reactor);
                    parked.send(parker.waker().clone()).unwrap();
                    while !left.load(SeqCst) {
                        parker.park(None);
                    }
                })
            })
            .collect();
        let wakers: Vec<Waker> = (0..3).map(|_| is_parked.recv().unwrap()).collect();
        thread::sleep(Duration::from_micros(20 * round));
        reactor.stop();
        eventually("the thread of the reactor ends", || run.is_finished());
        // They can still be woken.
        left.store(true, SeqCst);
        wakers.into_iter().for_each(Waker::wake);
        for thread in waiting {
            thread.join().unwrap();
        }
    }
}

/// Many threads that wait, one of them with the turn: each fires its own timers, wherever it waits.
#[test]
fn threads_that_take_turns_lose_no_timer() {
    let (reactor, run) = running();
    let fired = Arc::new(AtomicUsize::new(0));
    let nobody = nobody();
    thread::scope(|scope| {
        for number in 0..6_u64 {
            let (reactor, fired, nobody) = (&reactor, &fired, &nobody);
            scope.spawn(move || {
                let parker = Parker::new(reactor);
                for round in 0..300_u64 {
                    let woken = WokenOn::new(Some(parker.waker()));
                    let time = Duration::from_micros((number * 131 + round * 37) % 900);
                    let _timer = local_timer(nobody, Instant::now() + time, &Waker::from(woken.clone()));
                    let start = Instant::now();
                    while woken.thread().is_none() {
                        parker.park(Some(start + PATIENCE));
                        assert!(start.elapsed() < PATIENCE, "the timer was lost");
                    }
                    fired.fetch_add(1, SeqCst);
                }
            });
        }
    });
    assert_eq!(fired.load(SeqCst), 1800);
    reactor.stop();
    run.join().unwrap();
}
