//! The wheel, with a clock of the test's own: nothing here sleeps to see a timer fire.
#![allow(clippy::unwrap_used, clippy::expect_used, reason = "a test fails by panicking")]

use std::collections::BTreeMap;
use std::future::Future;
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering::SeqCst};
use std::sync::{Arc, Mutex, mpsc};
use std::task::{Context, Poll, Wake, Waker};
use std::thread;
use std::time::{Duration, Instant};

use gk_snap_timer::TimerScope::Global;
use gk_snap_timer::{Stopped, Timer, TimerWheel};

/// Counts its wake-ups.
#[derive(Default)]
struct Count(AtomicUsize);

impl Wake for Count {
    fn wake(self: Arc<Self>) {
        self.0.fetch_add(1, SeqCst);
    }
}

impl Count {
    fn get(&self) -> usize {
        self.0.load(SeqCst)
    }
}

/// A wheel, its beginning, and how often it called `notify`.
struct Bench {
    wheel: TimerWheel,
    start: Instant,
    notified: Arc<Count>,
}

impl Bench {
    fn new() -> Self {
        let start = Instant::now();
        let notified = Arc::new(Count::default());
        let count = notified.clone();
        Self { wheel: TimerWheel::new(start, move || count.clone().wake()), start, notified }
    }

    fn at(&self, millis: u64) -> Instant {
        self.start + Duration::from_millis(millis)
    }

    fn timer(&self, millis: u64) -> Pin<Box<Timer>> {
        Box::pin(Timer::new(&self.wheel.handle(), Global, self.at(millis)))
    }

    /// Processes up to a time and wakes at once.
    fn run_to(&self, millis: u64) {
        self.wheel.process(self.at(millis), Waker::wake);
    }

    fn next(&self) -> Option<u64> {
        self.wheel.next_wake().map(|next| (next - self.start).as_millis() as u64)
    }
}

fn poll(timer: &mut Pin<Box<Timer>>, waker: &Waker) -> Poll<Result<(), Stopped>> {
    timer.as_mut().poll(&mut Context::from_waker(waker))
}

/// With nothing set.
fn idle(wheel: &TimerWheel) -> Pin<Box<Timer>> {
    let mut timer = Box::pin(Timer::new(&wheel.handle(), Global, Instant::now()));
    timer.as_mut().disarm();
    timer
}

fn counter() -> (Arc<Count>, Waker) {
    let count = Arc::new(Count::default());
    (count.clone(), Waker::from(count))
}

const READY: Poll<Result<(), Stopped>> = Poll::Ready(Ok(()));
const STOPPED: Poll<Result<(), Stopped>> = Poll::Ready(Err(Stopped));

#[test]
fn fires_at_its_time_on_every_level() {
    // Around each border between levels, and beyond what the wheel covers (2^36 ms).
    let mut times = vec![1, 2, 63, 64, 65];
    times.extend((2..=7).flat_map(|level| [(1u64 << (6 * level)) - 1, 1 << (6 * level), (1 << (6 * level)) + 1]));
    for time in times {
        // From a wheel at 0, and from one that is on its way.
        for begin in [0, 61, 4095, (1 << 36) - 5] {
            let bench = Bench::new();
            // Only a wheel with a timer moves.
            let mut mover = bench.timer(begin);
            let _ = poll(&mut mover, Waker::noop());
            bench.run_to(begin);

            let (count, waker) = counter();
            let mut timer = bench.timer(begin + time);
            assert!(poll(&mut timer, &waker).is_pending());
            // As whoever waits does it: from one wake to the next.
            while let Some(next) = bench.next().filter(|next| *next < begin + time) {
                bench.run_to(next);
            }
            bench.run_to(begin + time - 1);
            assert_eq!(count.get(), 0, "{time} from {begin}: early");
            assert!(!timer.is_elapsed());
            bench.run_to(begin + time);
            assert_eq!(count.get(), 1, "{time} from {begin}: not fired");
            assert!(timer.is_elapsed());
            assert_eq!(poll(&mut timer, &waker), READY);
            assert_eq!(bench.next(), None);
        }
    }
}

#[test]
fn a_started_millisecond_counts_as_a_whole_one() {
    let bench = Bench::new();
    let deadline = bench.at(5) + Duration::from_nanos(1);
    let mut timer = Box::pin(Timer::new(&bench.wheel.handle(), Global, deadline));
    assert!(poll(&mut timer, Waker::noop()).is_pending());
    bench.wheel.process(bench.at(6) - Duration::from_nanos(1), Waker::wake);
    assert!(!timer.is_elapsed());
    bench.run_to(6);
    assert!(timer.is_elapsed());
}

#[test]
fn a_time_that_has_passed_is_ready_at_once() {
    let bench = Bench::new();
    let mut before = Box::pin(Timer::new(&bench.wheel.handle(), Global, bench.start));
    assert_eq!(poll(&mut before, Waker::noop()), READY);
    let mut mover = bench.timer(100);
    let _ = poll(&mut mover, Waker::noop());
    bench.run_to(100);
    assert_eq!(poll(&mut bench.timer(100), Waker::noop()), READY);
    assert_eq!(bench.next(), None);
}

#[test]
fn far_away_is_no_error() {
    let bench = Bench::new();
    // About as far as every system's clock goes.
    let mut timer = Box::pin(Timer::new(&bench.wheel.handle(), Global, bench.start + Duration::from_secs(1 << 32)));
    assert!(poll(&mut timer, Waker::noop()).is_pending());
    // Makes the wheel look at its slots.
    let _ = poll(&mut bench.timer(1), Waker::noop());
    bench.run_to(1);
    // It comes round on the top level, and stays.
    for _ in 0..3 {
        let next = bench.next().unwrap();
        bench.run_to(next);
        assert!(!timer.is_elapsed());
    }
    assert!(bench.next().is_some());
}

/// `PARITY.md`, W9: the original fires the second one two years late.
#[test]
fn one_a_whole_round_away_does_not_hold_up_the_others() {
    const ROUND: u64 = 1 << 36;
    let bench = Bench::new();
    let (count, waker) = counter();
    // In the top level's slot of this moment, for the next round.
    let mut far = bench.timer(ROUND + 5);
    let mut near = bench.timer(ROUND / 2);
    let _ = (poll(&mut far, Waker::noop()), poll(&mut near, &waker));
    bench.run_to(ROUND / 2);
    assert_eq!(count.get(), 1);
    assert!(!far.is_elapsed());
    bench.run_to(ROUND + 5);
    assert!(far.is_elapsed());
}

#[test]
fn only_a_new_first_timer_notifies() {
    let bench = Bench::new();
    let mut timers: Vec<_> = [50, 60, 50, 40].map(|time| bench.timer(time)).into();
    let seen: Vec<_> = timers
        .iter_mut()
        .map(|timer| {
            let _ = poll(timer, Waker::noop());
            bench.notified.get()
        })
        .collect();
    assert_eq!(seen, [1, 1, 1, 2]);
    // Later: it stays in its slot. Earlier than all: it moves.
    timers[1].as_mut().reset(bench.at(70));
    assert_eq!(bench.notified.get(), 2);
    timers[1].as_mut().reset(bench.at(10));
    assert_eq!(bench.notified.get(), 3);
    assert_eq!(bench.next(), Some(10));
}

#[test]
fn reset_moves_it_for_the_same_waker() {
    let bench = Bench::new();
    let (count, waker) = counter();
    let mut timer = bench.timer(50);
    let _ = poll(&mut timer, &waker);
    timer.as_mut().reset(bench.at(200));
    bench.run_to(199);
    assert_eq!(count.get(), 0);
    timer.as_mut().reset(bench.at(201));
    timer.as_mut().reset(bench.at(200));
    bench.run_to(200);
    assert_eq!(count.get(), 1);
    // Again, after it has fired. Its waker went with that.
    timer.as_mut().reset(bench.at(210));
    assert!(poll(&mut timer, &waker).is_pending());
    // Into the past: it fires at once.
    timer.as_mut().reset(bench.at(150));
    assert_eq!(count.get(), 2);
    assert_eq!(poll(&mut timer, &waker), READY);
}

#[test]
fn a_disarmed_timer_leaves_in_silence() {
    let bench = Bench::new();
    let (count, waker) = counter();
    let mut timer = bench.timer(50);
    let _ = poll(&mut timer, &waker);
    timer.as_mut().disarm();
    assert!(!timer.is_armed());
    assert_eq!(bench.next(), Some(50), "it stays in its slot");
    bench.run_to(50);
    assert_eq!((count.get(), bench.next()), (0, None));
    assert_eq!(Arc::strong_count(&count), 2, "the wheel dropped its waker");
    assert!(!timer.is_elapsed());

    // Nothing is set: pending, and no waker is kept.
    assert!(poll(&mut timer, &waker).is_pending());
    assert_eq!(Arc::strong_count(&count), 2);

    // Set again, now in time.
    timer.as_mut().reset(bench.at(100));
    assert!(poll(&mut timer, &waker).is_pending());
    timer.as_mut().disarm();
    timer.as_mut().reset(bench.at(120));
    bench.run_to(119);
    assert_eq!(count.get(), 0);
    bench.run_to(120);
    assert_eq!(count.get(), 1);
    timer.as_mut().disarm();
    assert!(!timer.is_elapsed(), "that it has fired is forgotten");
}

#[test]
fn a_timer_can_begin_with_nothing_set() {
    let bench = Bench::new();
    let mut timer = idle(&bench.wheel);
    assert!(!timer.is_armed());
    assert!(poll(&mut timer, Waker::noop()).is_pending());
    assert_eq!(bench.next(), None);
    timer.as_mut().reset(bench.at(3));
    assert!(timer.is_armed());
    bench.run_to(3);
    assert!(timer.is_elapsed());

    let mut never_polled = bench.timer(5);
    never_polled.as_mut().disarm();
    assert!(poll(&mut never_polled, Waker::noop()).is_pending());
    assert_eq!(bench.next(), None);
}

#[test]
fn the_last_task_that_polled_is_woken() {
    let bench = Bench::new();
    let ((first, first_waker), (second, second_waker)) = (counter(), counter());
    let mut timer = bench.timer(5);
    let _ = poll(&mut timer, &first_waker);
    let _ = poll(&mut timer, &first_waker);
    assert_eq!(Arc::strong_count(&first), 3, "the same waker is not cloned again");
    let _ = poll(&mut timer, &second_waker);
    assert_eq!(Arc::strong_count(&first), 2);
    bench.run_to(5);
    assert_eq!((first.get(), second.get()), (0, 1));
}

/// Runs a closure when woken.
struct Act<F>(F);

impl<F: Fn() + Send + Sync + 'static> Wake for Act<F> {
    fn wake(self: Arc<Self>) {
        (self.0)();
    }
}

type Shared = Arc<Mutex<Option<Pin<Box<Timer>>>>>;

#[test]
fn a_waker_may_drop_disarm_and_set_timers() {
    let bench = Bench::new();
    let (count, waker) = counter();
    let [dropped, disarmed, delayed]: [Shared; 3] = std::array::from_fn(|_| {
        let mut timer = bench.timer(5);
        let _ = poll(&mut timer, &waker);
        Arc::new(Mutex::new(Some(timer)))
    });
    let later = bench.at(9);
    let act = Act({
        let (dropped, disarmed, delayed) = (dropped.clone(), disarmed.clone(), delayed.clone());
        move || {
            drop(dropped.lock().unwrap().take());
            disarmed.lock().unwrap().as_mut().unwrap().as_mut().disarm();
            delayed.lock().unwrap().as_mut().unwrap().as_mut().reset(later);
        }
    });
    // Of the same millisecond, but registered on a lower level first: it fires before them.
    let mut first = bench.timer(4);
    let _ = poll(&mut first, &Waker::from(Arc::new(act)));
    // One pass takes all four out of the wheel's slots.
    bench.run_to(5);
    assert_eq!(count.get(), 0);
    assert_eq!(bench.next(), Some(9));
    bench.run_to(9);
    assert_eq!(count.get(), 1);
}

#[test]
fn timers_that_fire_together_can_drop_each_other() {
    // All in the list of what fires, when the first one's waker takes the others out of its middle and its ends.
    for order in [[1, 2, 3], [3, 2, 1], [2, 1, 3]] {
        let bench = Bench::new();
        let (count, waker) = counter();
        let mut first = bench.timer(5);
        let others: Arc<Mutex<BTreeMap<i32, Pin<Box<Timer>>>>> = Arc::default();
        let act = Act({
            let others = others.clone();
            move || {
                for key in order {
                    let timer = others.lock().unwrap().remove(&key);
                    drop(timer);
                }
            }
        });
        let _ = poll(&mut first, &Waker::from(Arc::new(act)));
        for key in 1..=4 {
            let mut timer = bench.timer(5);
            let _ = poll(&mut timer, &waker);
            others.lock().unwrap().insert(key, timer);
        }
        bench.run_to(5);
        assert_eq!(count.get(), 1, "only the fourth is left");
        assert_eq!(bench.next(), None);
    }
}

#[test]
fn stop_wakes_all_and_leaves_what_has_fired() {
    let bench = Bench::new();
    let (count, waker) = counter();
    let mut fired = bench.timer(1);
    let _ = poll(&mut fired, &waker);
    bench.run_to(1);
    let mut waiting: Vec<_> = [2, 100, 1 << 20].map(|time| bench.timer(time)).into();
    for timer in &mut waiting {
        let _ = poll(timer, &waker);
    }
    let mut unpolled = bench.timer(7);
    let mut idle = idle(&bench.wheel);
    let start = bench.start;

    // `drop` stops it.
    drop(bench);
    assert_eq!(count.get(), 4);
    assert_eq!(Arc::strong_count(&count), 2, "no timer holds a waker any more");
    assert_eq!(poll(&mut fired, &waker), READY);
    assert_eq!(poll(&mut unpolled, &waker), STOPPED);
    assert!(poll(&mut idle, &waker).is_pending());
    for timer in &mut waiting {
        assert_eq!(poll(timer, &waker), STOPPED);
        timer.as_mut().reset(start + Duration::from_secs(9));
        assert_eq!(poll(timer, &waker), STOPPED);
    }
}

/// xorshift: the same numbers each time.
struct Random(u64);

impl Random {
    fn below(&mut self, limit: u64) -> u64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        self.0 % limit
    }

    /// Mostly near, sometimes on the highest levels.
    fn distance(&mut self) -> u64 {
        let bits = [4, 7, 13, 19, 26, 37][self.below(6) as usize];
        self.below(1 << bits)
    }
}

/// Wakes by noting which timer it was.
struct Note(usize, Arc<Mutex<Vec<usize>>>);

impl Wake for Note {
    fn wake(self: Arc<Self>) {
        self.1.lock().unwrap().push(self.0);
    }
}

/// Random operations, against a map from timer to deadline.
#[test]
fn does_what_a_plain_map_does() {
    const TIMERS: usize = 40;
    let (seeds, steps) = if cfg!(miri) { (2, 300) } else { (60, 5000) };
    for seed in 1..=seeds {
        let mut random = Random(0x9E37_79B9_7F4A_7C15_u64.wrapping_mul(seed));
        let bench = Bench::new();
        let fired = Arc::new(Mutex::new(Vec::new()));
        let wakers: Vec<_> = (0..TIMERS).map(|index| Waker::from(Arc::new(Note(index, fired.clone())))).collect();
        let mut timers: Vec<Option<Pin<Box<Timer>>>> = (0..TIMERS).map(|_| None).collect();
        let mut model: BTreeMap<usize, u64> = BTreeMap::new();
        let mut now = 0;
        for step in 0..steps {
            let index = random.below(TIMERS as u64) as usize;
            match (random.below(10), &mut timers[index]) {
                (0..=3, slot @ None) => {
                    let when = now + 1 + random.distance();
                    let mut timer = bench.timer(when);
                    assert!(poll(&mut timer, &wakers[index]).is_pending());
                    *slot = Some(timer);
                    model.insert(index, when);
                }
                (0..=3, Some(timer)) => {
                    let when = now + 1 + random.distance();
                    timer.as_mut().reset(bench.at(when));
                    assert!(poll(timer, &wakers[index]).is_pending());
                    model.insert(index, when);
                }
                (4, Some(timer)) => {
                    timer.as_mut().disarm();
                    model.remove(&index);
                }
                (5, slot) => {
                    *slot = None;
                    model.remove(&index);
                }
                (6.., _) => {
                    // Half of the time to where the wheel wants to be called.
                    let target = match bench.next() {
                        Some(next) if random.below(2) == 0 => next.max(now),
                        _ => now + random.distance(),
                    };
                    now = target;
                    bench.run_to(now);
                    let fired = std::mem::take(&mut *fired.lock().unwrap());
                    let times: Vec<_> = fired.iter().map(|index| model.remove(index).expect("one that is set")).collect();
                    assert!(times.is_sorted(), "seed {seed}, step {step}: out of order: {times:?}");
                    assert!(times.iter().all(|time| *time <= now), "seed {seed}, step {step}: early");
                }
                _ => {}
            }
            let first = model.values().min().copied();
            assert!(first.is_none_or(|first| first > now), "seed {seed}, step {step}: one is late");
            assert!(first.is_none_or(|first| bench.next().is_some_and(|next| next <= first)), "seed {seed}, step {step}: called too late");
        }
    }
}

/// Threads set, move, disarm and drop timers, and hand them to each other, while two others process.
#[test]
fn timers_change_threads_while_others_fire() {
    let rounds: u64 = if cfg!(miri) { 25 } else { 5000 };
    let bench = Arc::new(Bench::new());
    let done = Arc::new(AtomicBool::new(false));
    let clock = Arc::new(AtomicUsize::new(0));
    let drivers: Vec<_> = (0..2)
        .map(|_| {
            let (bench, done, clock) = (bench.clone(), done.clone(), clock.clone());
            thread::spawn(move || {
                while !done.load(SeqCst) {
                    bench.run_to(clock.fetch_add(1, SeqCst) as u64);
                    thread::yield_now();
                }
            })
        })
        .collect();
    let (senders, receivers): (Vec<_>, Vec<_>) = (0..3).map(|_| mpsc::channel::<Pin<Box<Timer>>>()).unzip();
    let owners: Vec<_> = receivers
        .into_iter()
        .enumerate()
        .map(|(index, receiver)| {
            let next = senders[(index + 1) % 3].clone();
            let (bench, clock) = (bench.clone(), clock.clone());
            thread::spawn(move || {
                let mut random = Random(index as u64 + 77);
                for _ in 0..rounds {
                    let mut timer = receiver.try_recv().unwrap_or_else(|_| idle(&bench.wheel));
                    let when = clock.load(SeqCst) as u64 + random.below(100);
                    timer.as_mut().reset(bench.at(when));
                    let (_, waker) = counter();
                    let _ = poll(&mut timer, &waker);
                    match random.below(4) {
                        0 => timer.as_mut().disarm(),
                        1 => continue,
                        _ => {}
                    }
                    let _ = next.send(timer);
                }
            })
        })
        .collect();
    drop(senders);
    for owner in owners {
        owner.join().unwrap();
    }
    done.store(true, SeqCst);
    for driver in drivers {
        driver.join().unwrap();
    }
    // All timers are gone, so a last pass finds nothing.
    bench.run_to(1 << 40);
    assert_eq!(bench.next(), None);
}

/// The protocol of `TimerWheel`, as a reactor would follow it: one thread waits, and only `notify` tells it of an earlier timer.
#[test]
fn whoever_waits_hears_of_every_first_timer() {
    let rounds = if cfg!(miri) { 20 } else { 2000 };
    let waits = Arc::new(AtomicBool::new(false));
    let done = Arc::new(AtomicBool::new(false));
    let driver_thread = Arc::new(Mutex::new(None::<thread::Thread>));
    let wheel = Arc::new(TimerWheel::new(Instant::now(), {
        let (waits, driver_thread) = (waits.clone(), driver_thread.clone());
        move || {
            if waits.load(SeqCst)
                && let Some(thread) = &*driver_thread.lock().unwrap()
            {
                thread.unpark();
            }
        }
    }));
    let driver = thread::spawn({
        let (wheel, waits, done, driver_thread) = (wheel.clone(), waits.clone(), done.clone(), driver_thread.clone());
        move || {
            *driver_thread.lock().unwrap() = Some(thread::current());
            while !done.load(SeqCst) {
                waits.store(true, SeqCst);
                match wheel.next_wake() {
                    Some(next) => thread::park_timeout(next.saturating_duration_since(Instant::now())),
                    None => thread::park(),
                }
                waits.store(false, SeqCst);
                wheel.process(Instant::now(), Waker::wake);
            }
        }
    });

    struct Unpark(thread::Thread);
    impl Wake for Unpark {
        fn wake(self: Arc<Self>) {
            self.0.unpark();
        }
    }
    let waker = Waker::from(Arc::new(Unpark(thread::current())));
    for _ in 0..rounds {
        let begin = Instant::now();
        let mut timer = Box::pin(Timer::new(&wheel.handle(), Global, begin + Duration::from_micros(300)));
        while poll(&mut timer, &waker).is_pending() {
            // Without a wake-up lost this never takes that long.
            assert!(begin.elapsed() < Duration::from_secs(20), "nobody fired the timer");
            thread::park_timeout(Duration::from_secs(20));
        }
        assert!(begin.elapsed() >= Duration::from_micros(300), "early");
    }
    done.store(true, SeqCst);
    driver.thread().unpark();
    driver.join().unwrap();
}
