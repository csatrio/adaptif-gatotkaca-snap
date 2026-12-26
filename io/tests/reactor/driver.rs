//! Who polls which reactor, and how its thread sleeps and is woken (`PARITY.md`, T1 and T5).
#![allow(clippy::unwrap_used, clippy::expect_used, reason = "in a test, a missing value is the failure")]

use std::io::Write;
use std::net::{TcpListener, TcpStream};
use std::pin::pin;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering::SeqCst};
use std::sync::{Arc, Barrier, Mutex};
use std::task::{Context, Wake, Waker};
use std::thread::{self, ThreadId};
use std::time::{Duration, Instant};

use adaptif_gatotkaca_snap_io::{Async, Parker, Reactors};

/// The longest a test waits. Only a failure takes it.
const PATIENCE: Duration = Duration::from_secs(20);
/// How soon another thread has to have looked at a reactor whose own thread computes. It takes a millisecond; the rest is for a
/// machine that runs every test at once, where a thread that is woken waits for a CPU.
const SOON: Duration = Duration::from_secs(2);

fn eventually(what: &str, mut holds: impl FnMut() -> bool) {
    let start = Instant::now();
    while !holds() {
        assert!(start.elapsed() < PATIENCE, "not in time: {what}");
        thread::sleep(Duration::from_micros(200));
    }
}

/// Remembers which thread woke it, and when.
struct WokenOn(Mutex<Option<(ThreadId, Instant)>>);

impl WokenOn {
    fn new() -> Arc<Self> {
        Arc::new(Self(Mutex::new(None)))
    }

    fn thread(&self) -> Option<ThreadId> {
        self.0.lock().unwrap().map(|(thread, _)| thread)
    }

    fn at(&self) -> Option<Instant> {
        self.0.lock().unwrap().map(|(_, at)| at)
    }
}

impl Wake for WokenOn {
    fn wake(self: Arc<Self>) {
        *self.0.lock().unwrap() = Some((thread::current().id(), Instant::now()));
    }
}

/// A thread for each reactor, as the workers of a runtime are: it sleeps there, and while `busy[index]` is set it says that it runs
/// tasks and computes instead.
struct Workers {
    reactors: Arc<Reactors>,
    busy: Arc<Vec<AtomicBool>>,
    /// Which of them say that they are busy now.
    computing: Arc<Vec<AtomicBool>>,
    done: Arc<AtomicBool>,
    threads: Vec<thread::JoinHandle<()>>,
}

impl Workers {
    fn new(count: usize) -> Self {
        let reactors = Reactors::new(count).expect("pollers");
        let flags = || Arc::new((0..count).map(|_| AtomicBool::new(false)).collect::<Vec<_>>());
        let (busy, computing, done) = (flags(), flags(), Arc::new(AtomicBool::new(false)));
        let threads = (0..count).map(|index| {
            let (reactors, busy, computing, done) = (reactors.clone(), busy.clone(), computing.clone(), done.clone());
            thread::spawn(move || {
                reactors.enter(index);
                while !done.load(SeqCst) {
                    if busy[index].load(SeqCst) {
                        reactors.busy(index);
                        computing[index].store(true, SeqCst);
                        while busy[index].load(SeqCst) && !done.load(SeqCst) {
                            std::hint::spin_loop();
                        }
                        computing[index].store(false, SeqCst);
                    }
                    reactors.sleep(index, None);
                }
            })
        });
        Self { threads: threads.collect(), reactors, busy, computing, done }
    }

    /// How often each thread came back from its poller.
    fn wake_ups(&self) -> Vec<usize> {
        (0..self.threads.len()).map(|index| self.reactors.wake_ups_of(index)).collect()
    }

    fn ids(&self) -> Vec<ThreadId> {
        self.threads.iter().map(|thread| thread.thread().id()).collect()
    }

    /// Worker `index` computes from now on, and has said so.
    fn compute(&self, index: usize) {
        self.busy[index].store(true, SeqCst);
        self.reactors.wake(index);
        eventually("the worker is busy", || self.computing[index].load(SeqCst));
    }

    fn rest(&self, index: usize) {
        self.busy[index].store(false, SeqCst);
        eventually("the worker rests", || !self.computing[index].load(SeqCst));
    }

    fn end(self) {
        self.done.store(true, SeqCst);
        (0..self.threads.len()).for_each(|index| self.reactors.wake(index));
        self.threads.into_iter().for_each(|thread| thread.join().unwrap());
    }
}

/// A connected pair of sockets, the first of them in the reactors, and its first wait made on a thread that owns reactor `index`.
fn socket_in(reactors: &Arc<Reactors>, index: usize, waker: &Waker) -> (Arc<Async<TcpStream>>, TcpStream) {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let peer = TcpStream::connect(listener.local_addr().unwrap()).unwrap();
    let socket = Arc::new(Async::new(reactors, listener.accept().unwrap().0).unwrap());
    let (reactors, waiting, waker) = (reactors.clone(), socket.clone(), waker.clone());
    // The thread says that the reactor is its own only for this call; the worker that sleeps there is not disturbed.
    thread::spawn(move || {
        reactors.enter(index);
        assert!(waiting.poll_readable(&mut Context::from_waker(&waker)).is_pending());
    })
    .join()
    .unwrap();
    (socket, peer)
}

#[test]
fn an_event_wakes_only_the_thread_of_its_reactor() {
    let workers = Workers::new(4);
    let ids = workers.ids();
    for index in [0, 1, 2, 3, 1] {
        let woken = WokenOn::new();
        let (socket, mut peer) = socket_in(&workers.reactors, index, &Waker::from(woken.clone()));
        assert_eq!(workers.reactors.sources(index), 1);
        // The threads are back in their pollers.
        thread::sleep(Duration::from_millis(20));
        let before = workers.wake_ups();
        peer.write_all(b"x").unwrap();
        eventually("the event is seen", || woken.thread().is_some());
        assert_eq!(woken.thread(), Some(ids[index]));
        thread::sleep(Duration::from_millis(20));
        let woke: Vec<usize> = workers.wake_ups().iter().zip(before).map(|(now, before)| now - before).collect();
        assert!((0..4).all(|other| (woke[other] > 0) == (other == index)), "only its own thread came out of its poller: {woke:?}");
        drop(socket);
        assert_eq!(workers.reactors.sources(index), 0);
    }
    workers.end();
}

#[test]
fn threads_that_sleep_are_not_woken_by_nothing() {
    let workers = Workers::new(4);
    thread::sleep(Duration::from_millis(50));
    let before = workers.reactors.wake_ups();
    thread::sleep(Duration::from_millis(300));
    assert_eq!(workers.reactors.wake_ups(), before);
    workers.end();
}

/// R10, for each reactor: the thread that sleeps there is told of a timer that is earlier than the one it waits for.
#[test]
fn a_timer_set_from_another_thread_fires_on_time_on_the_thread_of_its_reactor() {
    let workers = Workers::new(3);
    let ids = workers.ids();
    for round in 0..30 {
        let (far, near) = (WokenOn::new(), WokenOn::new());
        // From a thread that owns none: they go to the reactors in turn. A far one first, so that the thread waits for long.
        let _far = workers.reactors.insert_timer(Instant::now() + Duration::from_secs(600), &Waker::from(far.clone())).expect("it runs");
        let when = Instant::now() + Duration::from_millis(3);
        let timer = workers.reactors.insert_timer(when, &Waker::from(near.clone())).expect("it runs");
        eventually("the timer fires", || near.thread().is_some());
        assert_eq!(near.thread(), Some(ids[Reactors::reactor_of(timer)]), "round {round}");
        let at = near.at().unwrap();
        assert!(at >= when);
        assert!(at < when + SOON, "late by {:?}", at - when);
        assert!(far.thread().is_none());
    }
    workers.end();
}

#[test]
fn a_timer_is_removed_from_the_reactor_it_is_in() {
    let workers = Workers::new(3);
    let wakers: Vec<_> = (0..9).map(|_| WokenOn::new()).collect();
    let when = Instant::now() + Duration::from_millis(30);
    let timers: Vec<_> = wakers.iter().map(|woken| workers.reactors.insert_timer(when, &Waker::from(woken.clone())).unwrap()).collect();
    let mut by_reactor = [0; 3];
    timers.iter().for_each(|timer| by_reactor[Reactors::reactor_of(*timer)] += 1);
    assert_eq!(by_reactor, [3, 3, 3], "in turn");
    // Every other one, from this thread, which owns none of the reactors.
    timers.iter().step_by(2).for_each(|timer| workers.reactors.remove_timer(when, *timer));
    eventually("those that are left fire", || wakers.iter().skip(1).step_by(2).all(|woken| woken.thread().is_some()));
    thread::sleep(Duration::from_millis(20));
    for (number, woken) in wakers.iter().enumerate() {
        assert_eq!(woken.thread().is_some(), number % 2 == 1, "timer {number}");
    }
    workers.end();
}

/// The thread of a reactor computes: its sockets are served by the thread that watches, at once.
#[test]
fn the_sockets_of_a_busy_reactor_are_served_by_another_thread() {
    for count in [2, 3, 5] {
        let workers = Workers::new(count);
        let ids = workers.ids();
        for index in 0..count {
            let woken = WokenOn::new();
            let (_socket, mut peer) = socket_in(&workers.reactors, index, &Waker::from(woken.clone()));
            workers.compute(index);
            thread::sleep(Duration::from_millis(10));
            assert!(woken.thread().is_none());
            let sent = Instant::now();
            peer.write_all(b"x").unwrap();
            eventually("the event is seen while the owner computes", || woken.thread().is_some());
            let took = woken.at().unwrap() - sent;
            assert!(took < SOON, "{count} threads, reactor {index}: it took {took:?}");
            let by = woken.thread().unwrap();
            assert!(by != ids[index] && ids.contains(&by), "{count} threads, reactor {index}: seen by {by:?}");
            workers.rest(index);
        }
        workers.end();
    }
}

/// The same for its timers: those set before it began to compute, and those set while it does.
#[test]
fn the_timers_of_a_busy_reactor_are_fired_by_another_thread() {
    let workers = Workers::new(3);
    let ids = workers.ids();
    for (index, id) in ids.iter().enumerate() {
        // From this thread, which owns no reactor: they go to the reactors in turn, so one in three stays.
        let set_in = |when: Instant, waker: Waker| loop {
            let timer = workers.reactors.insert_timer(when, &waker).expect("it runs");
            if Reactors::reactor_of(timer) == index {
                break;
            }
            workers.reactors.remove_timer(when, timer);
        };
        let (before, during, earlier) = (WokenOn::new(), WokenOn::new(), WokenOn::new());
        let first = Instant::now() + Duration::from_millis(40);
        set_in(first, Waker::from(before.clone()));
        workers.compute(index);
        let second = Instant::now() + Duration::from_millis(60);
        set_in(second, Waker::from(during.clone()));
        // Earlier than the one the kernel was told of.
        let third = Instant::now() + Duration::from_millis(15);
        set_in(third, Waker::from(earlier.clone()));
        for (name, woken, when) in [
            ("set while it computes, the earliest", &earlier, third),
            ("set before", &before, first),
            ("set while it computes", &during, second),
        ] {
            eventually("the timer fires while the owner computes", || woken.thread().is_some());
            let at = woken.at().unwrap();
            assert!(at >= when);
            let by = ids.iter().position(|id| Some(*id) == woken.thread());
            assert!(at < when + SOON, "reactor {index}, {name}: late by {:?}, fired by {by:?}", at - when);
            assert_ne!(woken.thread(), Some(*id));
        }
        workers.rest(index);
    }
    workers.end();
}

/// A thread that computes for long sets a timer itself, in its own reactor, and computes on: it is not told to the kernel as those of
/// other threads are, but whoever watches comes back for it.
#[test]
fn a_timer_that_a_busy_thread_sets_itself_is_fired_by_another() {
    let reactors = Reactors::new(2).expect("pollers");
    let done = Arc::new(AtomicBool::new(false));
    let watching = {
        let (reactors, done) = (reactors.clone(), done.clone());
        thread::spawn(move || {
            reactors.enter(1);
            while !done.load(SeqCst) {
                reactors.sleep(1, None);
            }
            thread::current().id()
        })
    };
    reactors.enter(0);
    reactors.busy(0);
    for _ in 0..5 {
        // Long enough for the other thread to have begun to watch.
        let begun = Instant::now();
        while begun.elapsed() < Duration::from_millis(5) {
            std::hint::spin_loop();
        }
        let woken = WokenOn::new();
        let when = Instant::now() + Duration::from_millis(3);
        reactors.insert_timer(when, &Waker::from(woken.clone())).expect("it runs");
        // This thread does not look at its reactor.
        while woken.thread().is_none() {
            assert!(when.elapsed() < PATIENCE, "the timer of the busy thread was not fired");
            std::hint::spin_loop();
        }
        let at = woken.at().unwrap();
        assert!(at >= when && at < when + SOON, "late by {:?}", at - when);
        assert_eq!(woken.thread(), Some(watching.thread().id()));
    }
    done.store(true, SeqCst);
    reactors.wake(1);
    watching.join().unwrap();
    reactors.rest(0);
    Reactors::leave();
}

/// After its thread is back, a reactor is its own again: the watch is taken back, and an event wakes one thread.
#[test]
fn a_reactor_that_was_busy_is_not_watched_once_its_thread_sleeps() {
    let workers = Workers::new(3);
    let ids = workers.ids();
    for (index, id) in ids.iter().enumerate() {
        workers.compute(index);
        workers.rest(index);
        let woken = WokenOn::new();
        let (_socket, mut peer) = socket_in(&workers.reactors, index, &Waker::from(woken.clone()));
        thread::sleep(Duration::from_millis(20));
        let before = workers.wake_ups();
        peer.write_all(b"x").unwrap();
        eventually("the event is seen", || woken.thread().is_some());
        assert_eq!(woken.thread(), Some(*id));
        thread::sleep(Duration::from_millis(20));
        let woke: Vec<usize> = workers.wake_ups().iter().zip(before).map(|(now, before)| now - before).collect();
        assert!((0..3).all(|other| (woke[other] > 0) == (other == index)), "only its own thread came out of its poller: {woke:?}");
    }
    workers.end();
}

/// Events keep coming for reactors whose threads compute, while the reactors are stopped: nothing hangs, and the threads can leave.
#[test]
fn stopping_while_a_reactor_is_watched() {
    for round in 0..40 {
        let workers = Workers::new(3);
        let wakers: Vec<_> = (0..3).map(|_| WokenOn::new()).collect();
        let sockets: Vec<_> = (0..3).map(|index| socket_in(&workers.reactors, index, &Waker::from(wakers[index].clone()))).collect();
        workers.compute(0);
        workers.compute(2);
        let writing = {
            let mut peers: Vec<TcpStream> = sockets.iter().map(|(_, peer)| peer.try_clone().unwrap()).collect();
            thread::spawn(move || {
                for _ in 0..50 {
                    peers.iter_mut().for_each(|peer| drop(peer.write_all(b"x")));
                }
            })
        };
        thread::sleep(Duration::from_micros(30 * round));
        workers.reactors.stop();
        writing.join().unwrap();
        // Whoever waits afterwards is told.
        for (socket, _) in &sockets {
            assert!(socket.poll_readable(&mut Context::from_waker(Waker::noop())).is_ready());
            assert!(pin!(socket.readable()).poll(&mut Context::from_waker(Waker::noop())).is_ready());
        }
        assert!(workers.reactors.insert_timer(Instant::now(), Waker::noop()).is_err());
        workers.end();
    }
}

/// A wake that comes while the thread is on its way into the poller, in the poller, or on its way out: none is lost.
#[test]
fn a_wake_up_ends_the_sleep_wherever_the_thread_is() {
    for count in [1, 2] {
        let reactors = Reactors::new(count).expect("pollers");
        let index = count - 1;
        reactors.enter(index);
        // Woken before: no wait, and that wake is used up by it.
        reactors.wake(index);
        reactors.sleep(index, None);
        let begun = Instant::now();
        reactors.sleep(index, Some(begun + Duration::from_millis(5)));
        assert!(begun.elapsed() >= Duration::from_millis(5), "that wake-up was used up");
        let gate = Arc::new(Barrier::new(2));
        for pause in (0..400).map(|step| Duration::from_nanos(700 * step)) {
            let (waking, at_gate) = (reactors.clone(), gate.clone());
            let waker = thread::spawn(move || {
                at_gate.wait();
                let start = Instant::now();
                while start.elapsed() < pause {
                    std::hint::spin_loop();
                }
                waking.wake(index);
            });
            gate.wait();
            let start = Instant::now();
            reactors.sleep(index, Some(start + PATIENCE));
            assert!(start.elapsed() < PATIENCE, "the wake-up was lost");
            waker.join().unwrap();
            // What is left of it, if the sleep had ended by itself.
            reactors.sleep(index, Some(Instant::now()));
        }
        Reactors::leave();
    }
}

/// Many threads set timers in each other's reactors and wait for them parked: none is forgotten.
#[test]
fn timers_from_many_threads_are_all_fired() {
    let workers = Workers::new(3);
    let fired = Arc::new(AtomicUsize::new(0));
    thread::scope(|scope| {
        for number in 0..6_u64 {
            let (reactors, fired) = (&workers.reactors, &fired);
            scope.spawn(move || {
                let parker = Parker::new(reactors);
                for round in 0..300_u64 {
                    let time = Duration::from_micros((number * 131 + round * 37) % 900);
                    reactors.insert_timer(Instant::now() + time, parker.waker()).expect("it runs");
                    let start = Instant::now();
                    parker.park(Some(start + PATIENCE));
                    assert!(start.elapsed() < PATIENCE, "the timer was lost");
                    fired.fetch_add(1, SeqCst);
                }
            });
        }
    });
    assert_eq!(fired.load(SeqCst), 1800);
    workers.end();
}

/// A runtime without workers: the one reactor is polled by the thread that waits, and only by it.
#[test]
fn a_thread_that_parks_polling_fires_its_timers_itself() {
    let reactors = Reactors::new(1).expect("a poller");
    let parker = Parker::new(&reactors);
    let woken = WokenOn::new();
    let when = Instant::now() + Duration::from_millis(2);
    reactors.insert_timer(when, &Waker::from(woken.clone())).expect("it runs");
    while woken.thread().is_none() {
        parker.park_polling(Some(Instant::now() + PATIENCE));
    }
    assert!(Instant::now() >= when);
    assert_eq!(woken.thread(), Some(thread::current().id()));
    // Its own waker ends the wait from another thread, wherever it finds this one.
    for pause in (0..200).map(|step| Duration::from_micros(5 * step)) {
        let waker = parker.waker().clone();
        let waking = thread::spawn(move || {
            thread::sleep(pause);
            waker.wake();
        });
        let start = Instant::now();
        parker.park_polling(Some(start + PATIENCE));
        assert!(start.elapsed() < PATIENCE, "the wake-up was lost");
        waking.join().unwrap();
    }
}
