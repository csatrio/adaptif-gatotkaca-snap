//! The timer thread.
#![allow(clippy::unwrap_used, reason = "a test fails by panicking")]

use std::future::Future;
use std::pin::Pin;
use std::sync::{Arc, Mutex, mpsc};
use std::task::{Context, Poll, Wake, Waker};
use std::thread;
use std::time::{Duration, Instant};

use gk_snap_timer::{GlobalTimer, Stopped, Timer, TimerScope, local};

const PATIENCE: Duration = Duration::from_secs(20);

struct Act<F>(F);

impl<F: Fn() + Send + Sync + 'static> Wake for Act<F> {
    fn wake(self: Arc<Self>) {
        (self.0)();
    }
}

fn act(what: impl Fn() + Send + Sync + 'static) -> Waker {
    Waker::from(Arc::new(Act(what)))
}

fn set(timer: &GlobalTimer, when: Instant, waker: &Waker) -> Pin<Box<Timer>> {
    let mut timer = Box::pin(Timer::new(&timer.handle(), TimerScope::Global, when));
    assert!(timer.as_mut().poll(&mut Context::from_waker(waker)).is_pending());
    timer
}

#[test]
fn it_fires_in_order_on_its_thread_and_survives_a_waker_that_panics() {
    let global = GlobalTimer::start("test-timer").unwrap();
    let (sender, receiver) = mpsc::channel();
    let start = Instant::now();
    let at = |number: u64, millis: u64| {
        let sender = sender.clone();
        let waker = act(move || {
            sender.send((number, Instant::now(), thread::current().name().map(String::from))).unwrap();
            assert_ne!(number, 1, "on purpose: a waker that panics");
        });
        set(&global, start + Duration::from_millis(millis), &waker)
    };
    // The later ones first: the thread has to be told of an earlier one.
    let _third = at(3, 160);
    let removed = at(9, 145);
    let _second = at(2, 130);
    let _first = at(1, 110);
    drop(removed);
    for (number, millis) in [(1, 110), (2, 130), (3, 160)] {
        let (came, when, thread) = receiver.recv_timeout(PATIENCE).unwrap();
        assert_eq!((came, thread.as_deref()), (number, Some("test-timer")));
        assert!(when >= start + Duration::from_millis(millis), "early");
    }
}

/// Each is set while the thread begins to wait, or is about to.
#[test]
fn it_hears_of_every_first_timer() {
    let global = GlobalTimer::start("test-timer").unwrap();
    let _far = set(&global, Instant::now() + PATIENCE * 10, Waker::noop());
    for round in 0..300 {
        let (sender, receiver) = mpsc::channel();
        let when = Instant::now() + Duration::from_micros(200 + round % 7 * 150);
        let _timer = set(&global, when, &act(move || sender.send(()).unwrap()));
        receiver.recv_timeout(PATIENCE).unwrap();
        assert!(Instant::now() >= when);
    }
}

#[test]
fn stop_wakes_who_waits_and_ends_the_thread() {
    let global = GlobalTimer::start("test-timer").unwrap();
    let (sender, receiver) = mpsc::channel();
    let mut timer = set(&global, Instant::now() + PATIENCE * 10, &act(move || sender.send(()).unwrap()));
    global.stop();
    receiver.try_recv().unwrap();
    assert_eq!(timer.as_mut().poll(&mut Context::from_waker(Waker::noop())), Poll::Ready(Err(Stopped)));
    // A second time, and once more when dropped.
    global.stop();
}

/// As when the last handle of a runtime goes with a task that a timer wakes.
#[test]
fn it_can_be_dropped_on_its_own_thread() {
    let global = GlobalTimer::start("test-timer").unwrap();
    let handle = global.handle();
    let held = Arc::new(Mutex::new(Some(global)));
    let (sender, receiver) = mpsc::channel();
    let waker = act({
        let held = held.clone();
        move || {
            drop(held.lock().unwrap().take());
            sender.send(()).unwrap();
        }
    });
    let mut timer = Box::pin(Timer::new(&handle, TimerScope::Global, Instant::now() + Duration::from_millis(20)));
    let _ = timer.as_mut().poll(&mut Context::from_waker(&waker));
    receiver.recv_timeout(PATIENCE).unwrap();
}

/// The waker of a disarmed timer is only dropped, on the timer thread, which every other timer needs.
#[test]
fn it_survives_a_waker_whose_destructor_panics() {
    struct Bomb;
    impl Wake for Bomb {
        fn wake(self: Arc<Self>) {
            unreachable!("the timer is disarmed");
        }
    }
    impl Drop for Bomb {
        fn drop(&mut self) {
            panic!("on purpose");
        }
    }
    let global = GlobalTimer::start("test-timer").unwrap();
    let now = Instant::now();
    let mut disarmed = set(&global, now + Duration::from_millis(30), &Waker::from(Arc::new(Bomb)));
    disarmed.as_mut().disarm();
    let (sender, receiver) = mpsc::channel();
    let _later = set(&global, now + Duration::from_millis(60), &act(move || sender.send(()).unwrap()));
    receiver.recv_timeout(PATIENCE).unwrap();
}

fn local_timer(global: &GlobalTimer, after: Duration) -> Pin<Box<Timer>> {
    Box::pin(Timer::new(&global.handle(), TimerScope::Local, Instant::now() + after))
}

/// Each timer is set by a thread that says it drives its timers, and then blocks until this one fires. The timer thread goes to sleep at any moment
/// meanwhile.
#[test]
fn it_steps_in_for_threads_that_do_not_come_back() {
    let global = GlobalTimer::start("test-timer").unwrap();
    thread::scope(|scope| {
        for number in 0..4 {
            let global = &global;
            scope.spawn(move || {
                let _driver = local::enter();
                for round in 0..200 {
                    let (sender, receiver) = mpsc::channel();
                    let waker = act(move || sender.send(thread::current().name().map(String::from)).unwrap());
                    let mut timer = local_timer(global, Duration::from_micros((number * 700 + round * 130) % 4000));
                    if timer.as_mut().poll(&mut Context::from_waker(&waker)).is_ready() {
                        continue;
                    }
                    // Unless the timer thread has fired it already: this thread may wait longer than that for a CPU.
                    assert!(local::next_wake().is_some() || timer.is_elapsed(), "it is not local");
                    let by = receiver.recv_timeout(PATIENCE).unwrap();
                    assert_eq!(by.as_deref(), Some("test-timer"));
                    assert!(Instant::now() >= timer.deadline(), "early");
                    assert_eq!(timer.as_mut().poll(&mut Context::from_waker(&waker)), Poll::Ready(Ok(())));
                }
            });
        }
    });
}

/// The timers of two runtimes are in the wheel of one thread. That of the first is due first, and the first goes.
#[test]
fn it_steps_in_also_when_the_first_timer_was_that_of_another_runtime() {
    for _ in 0..20 {
        let (gone, stays) = (GlobalTimer::start("gone").unwrap(), GlobalTimer::start("stays").unwrap());
        let _driver = local::enter();
        let mut first = local_timer(&gone, Duration::from_millis(10));
        assert!(first.as_mut().poll(&mut Context::from_waker(Waker::noop())).is_pending());
        let (sender, receiver) = mpsc::channel();
        let mut second = local_timer(&stays, Duration::from_millis(20));
        let waker = act(move || sender.send(()).unwrap());
        assert!(second.as_mut().poll(&mut Context::from_waker(&waker)).is_pending());
        drop(gone);
        receiver.recv_timeout(PATIENCE).unwrap();
        assert!(second.is_elapsed());
    }
}

/// A timeout that is far away, and one that is disarmed, do not keep an earlier one from being heard of.
#[test]
fn it_hears_of_an_earlier_local_timer_while_it_waits_for_a_later_one() {
    let global = GlobalTimer::start("test-timer").unwrap();
    let _driver = local::enter();
    let mut far = local_timer(&global, PATIENCE * 3);
    assert!(far.as_mut().poll(&mut Context::from_waker(Waker::noop())).is_pending());
    let mut gone = local_timer(&global, PATIENCE * 2);
    assert!(gone.as_mut().poll(&mut Context::from_waker(Waker::noop())).is_pending());
    gone.as_mut().disarm();
    // The thread waits for them by now.
    thread::sleep(Duration::from_millis(20));
    let (sender, receiver) = mpsc::channel();
    let waker = act(move || sender.send(()).unwrap());
    let mut soon = local_timer(&global, Duration::from_millis(5));
    assert!(soon.as_mut().poll(&mut Context::from_waker(&waker)).is_pending());
    receiver.recv_timeout(PATIENCE).unwrap();
    assert!(!far.is_elapsed());
}
