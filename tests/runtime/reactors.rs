//! A reactor for each worker: who sees an event, where a socket and a timer are, and who looks while a worker is busy.
#![allow(clippy::unwrap_used, clippy::expect_used, reason = "in a test, a missing value is the failure")]

use std::future::poll_fn;
use std::io::{Read, Write};
use std::num::NonZeroUsize;
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering::SeqCst};
use std::sync::mpsc::channel;
use std::sync::{Arc, Mutex};
use std::task::{Wake, Waker};
use std::thread;
use std::time::{Duration, Instant};

use adaptif_gatotkaca_runtime::net::{GatotkacaListener, GatotkacaNet, GatotkacaStreamRead, GatotkacaStreamWrite, ListenOptions};
use adaptif_gatotkaca_runtime::runtime::GatotkacaJoinHandle;
use adaptif_gatotkaca_runtime::timers::{GatotkacaDeadline, GatotkacaTimer};
use adaptif_gatotkaca_snap::net::TcpStream;
use adaptif_gatotkaca_snap::{RuntimeConfig, SnapHandle, SnapNet, SnapRuntime};

/// The longest a test waits. Only a failure takes it.
const PATIENCE: Duration = Duration::from_secs(20);
/// How long a worker computes in these tests, and how soon its reactor has to be served: long before that ends, also on a machine
/// that runs every test at once.
const COMPUTE: Duration = Duration::from_secs(6);
const SOON: Duration = Duration::from_secs(2);

fn runtime(workers: usize) -> SnapRuntime {
    SnapRuntime::new(&RuntimeConfig { worker_threads: NonZeroUsize::new(workers), max_blocking_threads: NonZeroUsize::new(4) }).unwrap()
}

fn eventually(what: &str, mut holds: impl FnMut() -> bool) {
    let start = Instant::now();
    while !holds() {
        assert!(start.elapsed() < PATIENCE, "not in time: {what}");
        thread::sleep(Duration::from_micros(200));
    }
}

/// How often each worker came back from its poller.
fn wake_ups(handle: &SnapHandle) -> Vec<usize> {
    (0..handle.worker_count()).map(|index| handle.reactors().wake_ups_of(index)).collect()
}

/// Waits until every worker is back in its poller and stays there: nobody wakes for a while. The count then.
fn settled(handle: &SnapHandle) -> Vec<usize> {
    let start = Instant::now();
    loop {
        let before = wake_ups(handle);
        thread::sleep(Duration::from_millis(40));
        if wake_ups(handle) == before {
            return before;
        }
        assert!(start.elapsed() < PATIENCE, "the workers do not come to rest");
    }
}

/// A server task that answers each byte with one, for a connection from a socket of std's, which no reactor knows. The worker of the
/// task, once it waits for the first byte.
fn echo(rt: &SnapRuntime) -> (std::net::TcpStream, usize) {
    let handle = rt.handle();
    let net = SnapNet::new(&handle);
    let listener = rt.block_on(net.bind_tcp("127.0.0.1:0".parse().unwrap(), ListenOptions::new())).unwrap();
    let client = std::net::TcpStream::connect(listener.local_addr().unwrap()).unwrap();
    client.set_nodelay(true).unwrap();
    let (said, worker) = channel();
    let at = handle.clone();
    handle.spawn(async move {
        let (mut stream, _) = listener.accept().await.unwrap();
        drop(listener);
        let mut told = Some(said);
        loop {
            // From its first wait on the socket is in the reactor of this worker.
            let (count, buf) = {
                let mut read = std::pin::pin!(stream.read(Vec::with_capacity(1)));
                poll_fn(|cx| {
                    let polled = read.as_mut().poll(cx);
                    if polled.is_pending()
                        && let Some(said) = told.take()
                    {
                        said.send(at.current_worker().unwrap()).unwrap();
                    }
                    polled
                })
                .await
            };
            if count.unwrap() == 0 {
                return;
            }
            stream.write_all(buf).await.0.unwrap();
        }
    });
    (client, worker.recv_timeout(PATIENCE).unwrap())
}

fn round_trip(client: &mut std::net::TcpStream) -> Duration {
    let start = Instant::now();
    client.write_all(b"x").unwrap();
    client.read_exact(&mut [0]).unwrap();
    start.elapsed()
}

/// Holds one worker with a task that computes, until the guard is dropped. Which worker.
fn compute(rt: &SnapRuntime) -> (usize, Arc<AtomicBool>) {
    let (handle, done) = (rt.handle(), Arc::new(AtomicBool::new(false)));
    let (said, worker) = channel();
    let until = done.clone();
    rt.handle().spawn(async move {
        said.send(handle.current_worker().unwrap()).unwrap();
        let start = Instant::now();
        while !until.load(SeqCst) && start.elapsed() < COMPUTE {
            std::hint::spin_loop();
        }
    });
    (worker.recv_timeout(PATIENCE).unwrap(), done)
}

/// Not with the sentry of Windows: there a thread that begins to work wakes the sentry (`io/src/watch/sentry.rs`).
#[cfg(not(any(windows, snap_sentry)))]
#[test]
fn an_event_wakes_the_worker_of_its_reactor_and_no_other() {
    let rt = runtime(4);
    let handle = rt.handle();
    let (mut client, worker) = echo(&rt);
    assert_eq!(handle.reactors().sources(worker), 1, "the socket is in the reactor of the worker that waits for it");
    // On a machine that runs every test at once the worker may be kept from its CPU for the half millisecond after which the
    // next one looks at its reactor. That one may wake then, in a few rounds; no other ever.
    let (watcher, mut watched) = ((worker + 1) % 4, 0);
    for _ in 0..10 {
        let before = settled(&handle);
        round_trip(&mut client);
        let woke: Vec<usize> = settled(&handle).iter().zip(before).map(|(now, before)| now - before).collect();
        assert!(woke[worker] > 0, "worker {worker} came out of its poller: {woke:?}");
        assert!(
            (0..4).all(|other| woke[other] == 0 || other == worker || other == watcher),
            "and no worker but {watcher} with it: {woke:?}"
        );
        watched += usize::from(woke[watcher] > 0);
    }
    assert!(watched <= 5, "in {watched} of 10 rounds the event woke a second worker");
}

#[test]
fn an_idle_runtime_wakes_nobody() {
    let rt = runtime(4);
    let handle = rt.handle();
    // With something to wait for in the reactors: sockets, and timers that are far away.
    let (mut client, _) = echo(&rt);
    let sleepers: Vec<_> = (0..8).map(|_| handle.spawn(GatotkacaTimer::sleep(&handle, Duration::from_secs(600)))).collect();
    for _ in 0..50 {
        round_trip(&mut client);
    }
    let before = settled(&handle);
    thread::sleep(Duration::from_secs(1));
    assert_eq!(wake_ups(&handle), before, "no thread left its poller for a second");
    sleepers.iter().for_each(|sleeper| sleeper.abort());
}

/// The socket is made on one worker, by its `accept`, and first waited for on another: it is in the reactor of the second.
#[test]
fn a_socket_joins_the_reactor_of_the_worker_that_first_waits_for_it() {
    let rt = runtime(3);
    let handle = rt.handle();
    let net = SnapNet::new(&handle);
    let listener = rt.block_on(net.bind_tcp("127.0.0.1:0".parse().unwrap(), ListenOptions::new())).unwrap();
    let mut client = std::net::TcpStream::connect(listener.local_addr().unwrap()).unwrap();
    let (made, is_made) = channel::<(TcpStream, usize)>();
    let (release, released) = channel::<()>();
    let at = handle.clone();
    let accepting = handle.spawn(async move {
        let (stream, _) = listener.accept().await.unwrap();
        made.send((stream, at.current_worker().unwrap())).unwrap();
        // Holds its worker, so that the other task is on another one.
        released.recv_timeout(PATIENCE).unwrap();
    });
    let (stream, made_on) = is_made.recv_timeout(PATIENCE).unwrap();
    let sources = |worker: usize| handle.reactors().sources(worker);
    let before: Vec<usize> = (0..3).map(sources).collect();
    let (said, waits_on) = channel();
    let at = handle.clone();
    let reading = handle.spawn(async move {
        let mut stream = stream;
        said.send(at.current_worker().unwrap()).unwrap();
        stream.read(Vec::with_capacity(1)).await.1
    });
    let waits_on = waits_on.recv_timeout(PATIENCE).unwrap();
    assert_ne!(waits_on, made_on);
    eventually("the socket is in the reactor of the worker that waits", || sources(waits_on) == before[waits_on] + 1);
    assert_eq!(sources(made_on), before[made_on], "and not in the one it was made on");
    client.write_all(b"x").unwrap();
    assert_eq!(rt.block_on(reading).unwrap(), b"x");
    // Gone with the socket.
    eventually("the socket left its reactor", || sources(waits_on) == before[waits_on]);
    release.send(()).unwrap();
    rt.block_on(accepting).unwrap();
}

/// A timer is in the reactor of the thread that set it. Another thread drops it, or sets it anew, and finds it there.
#[test]
fn a_timer_set_on_one_worker_is_dropped_and_reset_on_another() {
    struct Count(AtomicUsize);
    impl Wake for Count {
        fn wake(self: Arc<Self>) {
            self.0.fetch_add(1, SeqCst);
        }
    }
    let rt = runtime(3);
    let handle = rt.handle();
    let woken = Arc::new(Count(AtomicUsize::new(0)));
    let (set, is_set) = channel();
    let (release, released) = channel::<()>();
    let (timer, waker, at) = (handle.clone(), Waker::from(woken.clone()), handle.clone());
    let setting = handle.spawn(async move {
        // Both are set here, in the reactor of this worker, and wake nobody that runs.
        let mut sleep = Box::pin(GatotkacaTimer::sleep(&timer, Duration::from_millis(60)));
        let mut deadline = Box::pin(GatotkacaTimer::deadline(&timer));
        deadline.as_mut().arm(Duration::from_secs(600));
        let mut cx = std::task::Context::from_waker(&waker);
        assert!(sleep.as_mut().poll(&mut cx).is_pending());
        assert!(deadline.as_mut().poll_expired(&mut cx).is_pending());
        set.send((sleep, deadline, at.current_worker().unwrap())).unwrap();
        // Holds its worker, so that the other task is on another one.
        released.recv_timeout(PATIENCE).unwrap();
    });
    let (sleep, mut deadline, set_on) = is_set.recv_timeout(PATIENCE).unwrap();
    let at = handle.clone();
    let elsewhere = handle.spawn(async move {
        let here = at.current_worker().unwrap();
        // Taken out of the other reactor: it does not fire.
        drop(sleep);
        // Earlier than it was set for: moved to this worker's reactor, where it fires on time.
        let start = Instant::now();
        deadline.as_mut().arm(Duration::from_millis(20));
        poll_fn(|cx| deadline.as_mut().poll_expired(cx)).await;
        (here, start.elapsed())
    });
    let (reset_on, took) = rt.block_on(elsewhere).unwrap();
    assert_ne!(reset_on, set_on);
    assert!(took >= Duration::from_millis(20) && took < SOON, "it took {took:?}");
    thread::sleep(Duration::from_millis(100));
    assert_eq!(woken.0.load(SeqCst), 0, "the dropped timer, and the one that was set anew, did not fire where they had been set");
    release.send(()).unwrap();
    rt.block_on(setting).unwrap();
}

/// Two workers, each of which watches the other's reactor. One computes. Sockets that wait in its reactor are answered by the other
/// worker, long before it is done.
#[test]
fn the_sockets_of_a_worker_that_computes_are_served() {
    let rt = runtime(2);
    let mut connections: Vec<_> = (0..4).map(|_| echo(&rt)).collect();
    for (client, _) in &mut connections {
        round_trip(client);
    }
    // Which worker takes a task is the scheduler's choice: again, until it is one that has a socket in its reactor.
    for _ in 0..50 {
        let (busy, done) = compute(&rt);
        if connections.iter().all(|(_, worker)| *worker != busy) {
            done.store(true, SeqCst);
            connections.push(echo(&rt));
            continue;
        }
        let start = Instant::now();
        for (client, worker) in &mut connections {
            let took = round_trip(client);
            assert!(took < SOON, "a round trip of a socket of worker {worker} took {took:?} while worker {busy} computed");
        }
        assert!(start.elapsed() < COMPUTE, "all of it while the worker computed");
        done.store(true, SeqCst);
        return;
    }
    panic!("no socket was ever in the reactor of the worker that computed");
}

/// The same for timers that are due while the worker computes, set before it began and after.
#[test]
fn the_timers_of_a_worker_that_computes_fire() {
    let rt = runtime(2);
    let handle = rt.handle();
    // Set from this thread: they go to the two reactors in turn.
    let before: Vec<_> = (0..4).map(|_| Box::pin(GatotkacaTimer::sleep(&handle, Duration::from_millis(40)))).collect();
    let mut before: Vec<_> = before.into_iter().map(Some).collect();
    let late = Arc::new(Mutex::new(Vec::new()));
    let noted = late.clone();
    let due = Instant::now() + Duration::from_millis(40);
    // Polled once here, so that the timers are set, and then by a task.
    let mut pending = Vec::new();
    for sleep in &mut before {
        let mut sleep = sleep.take().unwrap();
        let polled = Pin::new(&mut sleep).poll(&mut std::task::Context::from_waker(Waker::noop()));
        assert!(polled.is_pending());
        pending.push(sleep);
    }
    let (_, done) = compute(&rt);
    let waiting = handle.spawn(async move {
        for sleep in pending {
            sleep.await;
            noted.lock().unwrap().push(Instant::now().saturating_duration_since(due));
        }
    });
    let after: Vec<_> = (0..4)
        .map(|_| {
            let (timer, start) = (handle.clone(), Instant::now());
            rt.block_on(async move {
                GatotkacaTimer::sleep(&timer, Duration::from_millis(10)).await;
                start.elapsed() - Duration::from_millis(10)
            })
        })
        .collect();
    rt.block_on(waiting).unwrap();
    done.store(true, SeqCst);
    let late: Vec<Duration> = late.lock().unwrap().iter().copied().chain(after).collect();
    assert!(late.iter().all(|late| *late < SOON), "late by {late:?} while a worker computed");
}

/// All workers but one are held by polls that block. The one that is left looks at every reactor: at the one it watches itself,
/// and through that one's poller at the next, whose watcher is held too, and so on.
#[test]
fn sockets_and_timers_are_served_while_all_workers_but_one_are_held() {
    const WORKERS: usize = 4;
    let rt = runtime(WORKERS);
    let handle = rt.handle();
    let mut connections: Vec<_> = (0..2 * WORKERS).map(|_| echo(&rt)).collect();
    for (client, _) in &mut connections {
        round_trip(client);
    }
    // Which workers take the tasks is the scheduler's choice: again, until a socket is in the reactor of one that is held.
    for _ in 0..50 {
        // One after the other, so that each finds a worker that is free.
        let held: Vec<_> = (1..WORKERS).map(|_| compute(&rt)).collect();
        let mut workers: Vec<usize> = held.iter().map(|(worker, _)| *worker).collect();
        workers.sort_unstable();
        workers.dedup();
        assert_eq!(workers.len(), WORKERS - 1, "each holds a worker of its own");
        if connections.iter().all(|(_, worker)| !workers.contains(worker)) {
            held.iter().for_each(|(_, done)| done.store(true, SeqCst));
            connections.push(echo(&rt));
            continue;
        }
        let start = Instant::now();
        for _ in 0..3 {
            for (client, worker) in &mut connections {
                let took = round_trip(client);
                assert!(took < SOON, "a round trip of a socket of worker {worker} took {took:?} while the workers {workers:?} were held");
            }
            // From this thread: in the reactors in turn, also in those of the held workers.
            for _ in 0..WORKERS {
                let (timer, begun) = (handle.clone(), Instant::now());
                rt.block_on(GatotkacaTimer::sleep(&timer, Duration::from_millis(5)));
                assert!(begun.elapsed() < SOON, "a timer took {:?} while the workers {workers:?} were held", begun.elapsed());
            }
        }
        assert!(start.elapsed() < COMPUTE, "all of it while they were held");
        held.iter().for_each(|(_, done)| done.store(true, SeqCst));
        return;
    }
    panic!("no socket was ever in the reactor of a worker that was held");
}

/// The thread of a worker blocks inside `block_in_place`: a thread of the blocking pool takes its place, reactor and all.
#[test]
fn the_sockets_of_a_worker_inside_block_in_place_are_served() {
    for workers in [1, 2] {
        let rt = runtime(workers);
        let handle = rt.handle();
        let mut connections: Vec<_> = (0..2).map(|_| echo(&rt)).collect();
        let (entered, is_inside) = channel();
        let (release, released) = channel::<()>();
        let blocking = handle.clone();
        let blocked = handle.spawn(async move {
            blocking.block_in_place(|| {
                entered.send(()).unwrap();
                released.recv_timeout(PATIENCE).unwrap();
            });
        });
        is_inside.recv_timeout(PATIENCE).unwrap();
        for _ in 0..3 {
            for (client, _) in &mut connections {
                assert!(round_trip(client) < PATIENCE / 4);
            }
        }
        // And a timer of this thread's, which a worker's reactor holds.
        rt.block_on(GatotkacaTimer::sleep(&handle, Duration::from_millis(5)));
        release.send(()).unwrap();
        rt.block_on(blocked).unwrap();
    }
}

/// A thread of pinned tasks has a reactor of its own: its timers and sockets wake it, and no worker.
#[test]
fn a_pinned_thread_sleeps_in_a_reactor_of_its_own() {
    let rt = runtime(2);
    let handle = rt.handle();
    let timer = handle.clone();
    let pinned = handle.spawn_local_on(1, move || async move {
        let here = thread::current().id();
        for _ in 0..5 {
            GatotkacaTimer::sleep(&timer, Duration::from_millis(5)).await;
            assert_eq!(thread::current().id(), here);
        }
        thread::current().name().map(str::to_owned)
    });
    let before = settled(&handle);
    assert_eq!(rt.block_on(pinned).unwrap().as_deref(), Some("snap-pinned-1"));
    // The reactors of the pinned threads follow the workers': this one is the fourth.
    assert!(handle.reactors().wake_ups_of(2 + 1) >= 5);
    let woke: usize = wake_ups(&handle).iter().zip(before).map(|(now, before)| now - before).sum();
    // The thread in `block_on` is told by the pinned thread, not through a worker.
    assert_eq!(woke, 0, "no worker woke for the timers of the pinned thread");
}
