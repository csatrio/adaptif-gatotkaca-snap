//! `gatotkaca_snap_core::timer::shared::contracts` on our own types, by code that knows the traits alone.
#![allow(clippy::unwrap_used, reason = "a test fails by panicking")]

use std::pin::Pin;
use std::sync::atomic::{AtomicUsize, Ordering::SeqCst};
use std::sync::{Arc, mpsc};
use std::task::{Context, Poll, Wake, Waker};
use std::thread::{self, Thread};
use std::time::{Duration, Instant};

use gatotkaca_snap_core::timer::shared::contracts::{Deadline, TimerDrive, TimerError, TimerFuture, TimerGlobal, TimerLocal, Timers};
use gatotkaca_snap_core::timer::{TimerThread, local};

/// Only a failure takes that long.
const PATIENCE: Duration = Duration::from_secs(20);
const SOON: Duration = Duration::from_millis(20);
const FAR: Duration = Duration::from_secs(3600);

/// Counts, and ends a park.
struct Told(AtomicUsize, Thread);

impl Wake for Told {
    fn wake(self: Arc<Self>) {
        self.0.fetch_add(1, SeqCst);
        self.1.unpark();
    }
}

impl Told {
    fn new() -> (Arc<Self>, Waker) {
        let told = Arc::new(Self(AtomicUsize::new(0), thread::current()));
        (told.clone(), Waker::from(told))
    }

    fn count(&self) -> usize {
        self.0.load(SeqCst)
    }

    fn wait(&self) {
        let start = Instant::now();
        while self.count() == 0 {
            assert!(start.elapsed() < PATIENCE, "nobody was told");
            thread::park_timeout(PATIENCE);
        }
    }
}

struct Panics;

impl Wake for Panics {
    fn wake(self: Arc<Self>) {
        panic!("on purpose: a waker that panics");
    }
}

fn after<T: Timers>(timers: &T, limit: Duration) -> Pin<Box<T::Timer>> {
    Box::pin(timers.timer(Deadline::after(limit)))
}

fn poll(timer: &mut Pin<Box<impl TimerFuture>>, waker: &Waker) -> Poll<Result<(), TimerError>> {
    timer.as_mut().poll(&mut Context::from_waker(waker))
}

/// What a timer promises, whoever drives it: `wait` returns once somebody may have fired it.
fn a_timer_keeps_its_contract(timers: &impl Timers, mut wait: impl FnMut()) {
    let mut timer = after(timers, SOON);
    assert!(timer.is_armed() && !timer.is_elapsed());
    timer.as_mut().disarm();
    assert!(!timer.is_armed() && poll(&mut timer, Waker::noop()).is_pending());
    let end = Deadline::after(SOON);
    timer.as_mut().reset(end);
    assert_eq!(timer.deadline(), end);
    let (told, waker) = Told::new();
    let start = Instant::now();
    while poll(&mut timer, &waker).is_pending() {
        assert!(start.elapsed() < PATIENCE, "it did not fire");
        wait();
    }
    assert!(end.is_over(), "early");
    assert!(timer.is_elapsed() && timer.is_armed() && told.count() <= 1);
    assert_eq!(poll(&mut timer, &waker), Poll::Ready(Ok(())), "it stays so");
    timer.as_mut().reset(Deadline::Never);
    assert!(!timer.is_elapsed() && poll(&mut timer, &waker).is_pending());
}

/// Engine 1 of the readme, by the trait alone.
fn drive_once(timers: &impl TimerLocal) {
    let (_, waker) = Told::new();
    match timers.poll_timers(Instant::now(), &waker).unwrap() {
        Some(next) => thread::park_timeout(next.saturating_duration_since(Instant::now())),
        None => thread::yield_now(),
    }
}

fn an_earlier_timer_tells_the_driver(timers: &impl TimerDrive, set: impl Fn(Duration)) {
    let (told, waker) = Told::new();
    let _ = timers.poll_timers(Instant::now(), &waker).unwrap();
    set(FAR);
    // Not at once: the timer thread may be the one that tells.
    told.wait();
    let (told, waker) = Told::new();
    let next = timers.poll_timers(Instant::now(), &waker).unwrap();
    assert_eq!(next, timers.next_wake());
    set(FAR / 2);
    told.wait();
}

#[test]
fn the_timers_of_a_thread_are_local_timers() {
    let driver = local::enter();
    a_timer_keeps_its_contract(&driver, || drive_once(&driver));
    let timers = [FAR, FAR / 2].map(|limit| (limit, std::cell::RefCell::new(after(&driver, limit))));
    an_earlier_timer_tells_the_driver(&driver, |limit| {
        let (_, timer) = timers.iter().find(|(of, _)| *of == limit).unwrap();
        assert!(poll(&mut timer.borrow_mut(), Waker::noop()).is_pending());
    });
    // The functions and the trait are of the same wheel.
    assert_eq!(driver.next_wake(), local::next_wake());
    assert!(driver.next_wake().is_some());
}

#[test]
fn who_drives_a_thread_is_returned_the_panic_of_a_waker() {
    let driver = local::enter();
    let (told, waker) = Told::new();
    let (mut first, mut second) = (after(&driver, SOON), after(&driver, SOON));
    assert!(poll(&mut first, &Waker::from(Arc::new(Panics))).is_pending());
    assert!(poll(&mut second, &waker).is_pending());
    let late = Instant::now() + SOON * 2;
    assert_eq!(driver.fire_due(late).unwrap_err().into_payloads().len(), 1);
    assert_eq!(told.count(), 1, "the other one is woken all the same");
    assert!(!driver.fire_due(late).unwrap());
}

#[test]
fn a_thread_that_stops_driving_tells_driver_and_waiters() {
    let driver = local::enter();
    let ((driving, driver_waker), (waiting, waker)) = (Told::new(), Told::new());
    let mut timer = after(&driver, FAR);
    assert!(poll(&mut timer, &waker).is_pending());
    let _ = driver.poll_timers(Instant::now(), &driver_waker).unwrap();
    assert_eq!((driving.count(), waiting.count()), (0, 0));
    let suspended = local::suspend();
    assert_eq!((driving.count(), waiting.count()), (1, 1));
    assert_eq!(poll(&mut timer, &waker), Poll::Ready(Err(TimerError::Stopped)));

    // Meanwhile nobody would fire one, and the driver must not wait.
    assert_eq!(poll(&mut after(&driver, FAR), &waker), Poll::Ready(Err(TimerError::Stopped)));
    assert_eq!(driver.poll_timers(Instant::now(), &driver_waker).unwrap(), None);
    assert_eq!(driving.count(), 2);
    assert_eq!((driver.next_wake(), driver.fire_due(Instant::now()).unwrap()), (None, false));
    drop(suspended);
    assert!(poll(&mut after(&driver, FAR), &waker).is_pending());
}

#[test]
fn the_timers_of_the_timer_thread_are_global_timers() {
    fn is_global(timers: &impl TimerGlobal) {
        a_timer_keeps_its_contract(timers, || thread::sleep(Duration::from_millis(1)));
        // From any thread.
        thread::scope(|scope| {
            scope.spawn(|| a_timer_keeps_its_contract(timers, || thread::sleep(Duration::from_millis(1))));
        });
    }
    let global = TimerThread::start("test-timer").unwrap();
    is_global(global.timers());
    let timers = [FAR, FAR / 2].map(|limit| (limit, std::sync::Mutex::new(after(global.timers(), limit))));
    an_earlier_timer_tells_the_driver(global.timers(), |limit| {
        let (_, timer) = timers.iter().find(|(of, _)| *of == limit).unwrap();
        assert!(poll(&mut timer.lock().unwrap(), Waker::noop()).is_pending());
    });
}

/// The wheel keeps one waker. That of another driver must not keep the thread from hearing of a timer.
#[test]
fn another_driver_does_not_silence_the_timer_thread() {
    let global = TimerThread::start("test-timer").unwrap();
    for _ in 0..20 {
        // The thread waits by then, and for nothing.
        thread::sleep(Duration::from_millis(2));
        let _ = global.timers().poll_timers(Instant::now(), Waker::noop()).unwrap();
        let (told, waker) = Told::new();
        let mut timer = after(global.timers(), Duration::from_millis(3));
        assert!(poll(&mut timer, &waker).is_pending());
        told.wait();
    }
}

/// The thread asks the wheel again after each wait, with its own waker. Who else drives has to hear that theirs is gone, but only then.
#[test]
fn the_timer_thread_does_not_silence_another_driver() {
    let global = TimerThread::start("test-timer").unwrap();
    let mut timer = after(global.timers(), SOON * 5);
    assert!(poll(&mut timer, Waker::noop()).is_pending());
    // The thread has heard of the timer, and waits for it.
    thread::sleep(SOON);
    let (told, waker) = Told::new();
    for _ in 0..10 {
        let _ = global.timers().poll_timers(Instant::now(), &waker).unwrap();
    }
    // One or two if the thread was held up until now.
    assert!(told.count() < 5 || timer.deadline().is_over(), "polling again wakes nobody, or it would go on for ever");
    told.wait();
}

#[test]
fn another_driver_hears_of_the_end_of_the_timer_thread() {
    let global = TimerThread::start("test-timer").unwrap();
    let timers = global.timers().clone();
    let (sender, receiver) = mpsc::channel();
    let driver = thread::spawn(move || {
        let (_, waker) = Told::new();
        while !timers.handle().is_stopped() {
            let next = timers.poll_timers(Instant::now(), &waker).unwrap();
            let _ = sender.send(());
            assert_eq!(next, None);
            thread::park();
        }
    });
    receiver.recv_timeout(PATIENCE).unwrap();
    drop(global);
    let start = Instant::now();
    while !driver.is_finished() {
        assert!(start.elapsed() < PATIENCE, "it waits for ever");
        thread::sleep(Duration::from_millis(1));
    }
    driver.join().unwrap();
}
