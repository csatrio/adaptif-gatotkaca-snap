//! The timers of a thread: which wheel they are in, and that none is lost when threads change.
#![allow(clippy::unwrap_used, reason = "a test fails by panicking")]

use std::future::Future;
use std::pin::Pin;
use std::sync::atomic::{AtomicUsize, Ordering::SeqCst};
use std::sync::{Arc, mpsc};
use std::task::{Context, Poll, Wake, Waker};
use std::thread;
use std::time::{Duration, Instant};

use adaptif_gatotkaca_timers::contracts::TimerDrive;
use gk_snap_timer::{Deadline, Timer, TimerError, TimerScope, TimerWheel, local};

/// Only a failure takes that long.
const PATIENCE: Duration = Duration::from_secs(20);
const SOON: Duration = Duration::from_millis(20);

#[derive(Default)]
struct Count(AtomicUsize);

impl Wake for Count {
    fn wake(self: Arc<Self>) {
        self.0.fetch_add(1, SeqCst);
    }
}

fn counter() -> (Arc<Count>, Waker) {
    let count = Arc::new(Count::default());
    (count.clone(), Waker::from(count))
}

fn poll(timer: &mut Timer, waker: &Waker) -> Poll<Result<(), TimerError>> {
    Pin::new(timer).poll(&mut Context::from_waker(waker))
}

/// The wheel for all, which only the test drives.
fn global() -> TimerWheel {
    TimerWheel::new(Instant::now())
}

fn timer(global: &TimerWheel, scope: TimerScope, after: Duration) -> Timer {
    Timer::new(&global.into(), scope, Instant::now() + after)
}

/// Waits as a thread does that polls.
fn drive_until(mut done: impl FnMut() -> bool) {
    let start = Instant::now();
    while !done() {
        assert!(start.elapsed() < PATIENCE, "a timer was lost");
        let left = local::next_wake().map_or(Duration::from_millis(1), |next| next.saturating_duration_since(Instant::now()));
        thread::park_timeout(left);
        local::process();
    }
}

#[test]
fn a_local_timer_is_driven_by_its_thread_and_a_global_one_is_not() {
    let global = global();
    let _driver = local::enter();
    let ((here, here_waker), (there, there_waker)) = (counter(), counter());
    let mut local = timer(&global, TimerScope::Local, SOON);
    assert_eq!(local::next_wake(), None);
    assert!(poll(&mut local, &here_waker).is_pending());
    assert_eq!(global.next_wake(), None);
    assert!(Deadline::from(local::next_wake().unwrap()) >= local.deadline());

    let mut shared = timer(&global, TimerScope::Global, SOON);
    assert!(poll(&mut shared, &there_waker).is_pending());
    // Under Miri 20 ms may have gone by already.
    assert!(!local::process() || local.deadline().is_over(), "early");
    drive_until(|| here.0.load(SeqCst) == 1);
    assert!(local.deadline().is_over());
    assert_eq!(poll(&mut local, &here_waker), Poll::Ready(Ok(())));

    thread::sleep(SOON);
    assert!(!local::process());
    assert_eq!(there.0.load(SeqCst), 0);
    assert_eq!(global.fire_due(Instant::now()).ok(), Some(true));
    assert_eq!(there.0.load(SeqCst), 1);
}

#[test]
fn on_a_thread_that_does_not_poll_it_is_a_global_one() {
    let global = global();
    let mut timer = timer(&global, TimerScope::Local, PATIENCE);
    let (count, waker) = counter();
    assert!(poll(&mut timer, &waker).is_pending());
    assert!(global.next_wake().is_some());
    assert_eq!(local::next_wake(), None);
    // And moves here once the thread polls.
    let _driver = local::enter();
    timer.reset(Instant::now() + SOON);
    assert!(local::next_wake().is_some());
    drive_until(|| count.0.load(SeqCst) == 1);
}

#[test]
fn it_follows_the_task_to_another_thread() {
    let global = global();
    let _driver = local::enter();
    let mut timer = timer(&global, TimerScope::Local, SOON);
    let (count, waker) = counter();
    assert!(poll(&mut timer, &waker).is_pending());
    thread::scope(|scope| {
        let there = scope.spawn(|| {
            let _driver = local::enter();
            assert!(poll(&mut timer, &waker).is_pending() || timer.deadline().is_over());
            // The first thread does nothing meanwhile.
            drive_until(|| timer.is_elapsed());
            assert!(timer.deadline().is_over());
        });
        there.join().unwrap();
    });
    assert_eq!(count.0.load(SeqCst), 1);
    // It has left nothing behind but a look for nothing.
    thread::sleep(SOON);
    assert!(!local::process());
    assert_eq!(local::next_wake(), None);
}

#[test]
fn a_thread_that_stops_polling_wakes_who_waits_for_its_timers() {
    let global = global();
    let (count, waker) = counter();
    let mut timer = timer(&global, TimerScope::Local, PATIENCE);
    let driver = local::enter();
    {
        // Another one on the same thread, as of a `block_on` in a `block_on`.
        let _inner = local::enter();
        assert!(poll(&mut timer, &waker).is_pending());
    }
    assert!(local::next_wake().is_some(), "the first one still drives it");
    assert_eq!(count.0.load(SeqCst), 0);
    {
        let _blocks = local::suspend();
        assert_eq!((count.0.load(SeqCst), local::next_wake()), (1, None));
        assert!(poll(&mut timer, &waker).is_pending(), "it is not the global wheel that stopped");
        assert!(global.next_wake().is_some());
        // What is started inside drives timers of its own.
        let _inner = local::enter();
        assert!(poll(&mut timer, &waker).is_pending());
        assert!(local::next_wake().is_some());
    }
    assert_eq!(count.0.load(SeqCst), 2);
    assert!(poll(&mut timer, &waker).is_pending());
    assert!(local::next_wake().is_some(), "the thread polls again");
    drop(driver);
    assert_eq!((count.0.load(SeqCst), local::next_wake()), (3, None));
    assert!(poll(&mut timer, &waker).is_pending());
    drop(global);
    assert_eq!(count.0.load(SeqCst), 4);
    assert_eq!(poll(&mut timer, &waker), Poll::Ready(Err(TimerError::Stopped)));
}

/// Timers go round between threads that poll, block and end; each fires once, and not early.
#[test]
fn none_is_lost_between_threads() {
    const THREADS: usize = 3;
    let timers: usize = if cfg!(miri) { 12 } else { 600 };
    let global = global();
    let left = AtomicUsize::new(timers);
    let (senders, receivers): (Vec<_>, Vec<_>) = (0..THREADS).map(|_| mpsc::channel::<Timer>()).unzip();
    for number in 0..timers {
        let after = Duration::from_millis(1 + number as u64 % 30);
        senders[number % THREADS].send(timer(&global, TimerScope::Local, after)).unwrap();
    }
    thread::scope(|scope| {
        for (index, receiver) in receivers.into_iter().enumerate() {
            let (next, left) = (senders[(index + 1) % THREADS].clone(), &left);
            scope.spawn(move || {
                let _driver = local::enter();
                let mut kept: Vec<Timer> = Vec::new();
                let mut round = 0;
                drive_until(|| {
                    round += 1;
                    kept.extend(receiver.try_iter());
                    kept.retain_mut(|timer| {
                        let done = poll(timer, Waker::noop()).is_ready();
                        if done {
                            assert!(timer.deadline().is_over(), "early");
                            left.fetch_sub(1, SeqCst);
                        }
                        !done
                    });
                    if round % 3 == index {
                        kept.drain(..kept.len() / 2).for_each(|timer| drop(next.send(timer)));
                    }
                    if round % 7 == 0 {
                        drop(local::suspend());
                    }
                    left.load(SeqCst) == 0
                });
            });
        }
    });
}

/// The guards may go in any order: a driver that goes while the thread is suspended is not given back.
#[test]
fn a_driver_that_goes_while_the_thread_is_suspended_stays_gone() {
    let global = global();
    let (_, waker) = counter();
    let driver = local::enter();
    let blocks = local::suspend();
    drop(driver);
    {
        let mut timer = timer(&global, TimerScope::Local, SOON);
        assert!(poll(&mut timer, &waker).is_pending());
        assert!(local::next_wake().is_none(), "the thread is suspended, and has a wheel");
    }
    drop(blocks);
    // Nobody drives this thread's timers now: one that is polled here is a global one.
    let mut timer = timer(&global, TimerScope::Local, SOON);
    assert!(poll(&mut timer, &waker).is_pending());
    assert!(global.next_wake().is_some(), "the timer is in a wheel that nobody drives");
    assert!(local::next_wake().is_none());
}

/// Nobody drives the wheel of a thread that is gone, whatever became of its guard.
#[test]
fn a_thread_that_ends_with_a_leaked_guard_wakes_who_waits_for_its_timers() {
    let global = global();
    let (count, waker) = counter();
    let mut timer = timer(&global, TimerScope::Local, PATIENCE);
    // Not a scoped one: `join` of that may return before the thread-locals are gone.
    let there = thread::spawn({
        let waker = waker.clone();
        move || {
            std::mem::forget(local::enter());
            assert!(poll(&mut timer, &waker).is_pending());
            assert!(local::next_wake().is_some());
            timer
        }
    });
    let mut timer = there.join().unwrap();
    assert_eq!(count.0.load(SeqCst), 1);
    assert!(poll(&mut timer, &waker).is_pending());
    assert!(global.next_wake().is_some(), "it goes on elsewhere");
}
