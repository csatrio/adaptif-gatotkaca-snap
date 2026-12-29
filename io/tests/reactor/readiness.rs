//! The runtime interface's readiness contract. Adapted from the tests of `adaptif-gatotkaca-runtime`.
#![cfg(unix)]
#![allow(clippy::expect_used, reason = "in a test, a missing value is the failure")]

use std::future::Future;
use std::io::{ErrorKind, PipeReader, PipeWriter, Read, Write};
use std::os::fd::{AsRawFd, OwnedFd};
use std::os::unix::net::UnixStream;
use std::pin::pin;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, OnceLock};
use std::task::{Context, Poll, Wake, Waker};
use std::thread;
use std::time::{Duration, Instant};

use adaptif_gatotkaca_runtime::readiness::{GatotkacaReadiness, GatotkacaRegistration};
use adaptif_gatotkaca_snap_io::{Reactor, Readiness, Registration};

fn reactor() -> &'static Arc<Reactor> {
    static REACTOR: OnceLock<Arc<Reactor>> = OnceLock::new();
    REACTOR.get_or_init(|| {
        let reactor = Reactor::new().expect("a poller");
        let running = reactor.clone();
        thread::spawn(move || running.run());
        reactor
    })
}

struct Unpark(thread::Thread, AtomicBool);

impl Wake for Unpark {
    fn wake(self: Arc<Self>) {
        self.1.store(true, Ordering::Release);
        self.0.unpark();
    }
}

/// Whether `wait` completes within `limit`.
fn completes(wait: impl Future<Output = std::io::Result<()>>, limit: Duration) -> bool {
    let woken = Arc::new(Unpark(thread::current(), AtomicBool::new(false)));
    let waker = Waker::from(woken.clone());
    let mut wait = pin!(wait);
    let end = Instant::now() + limit;
    loop {
        if let Poll::Ready(result) = wait.as_mut().poll(&mut Context::from_waker(&waker)) {
            result.expect("the reactor runs");
            return true;
        }
        let left = end.saturating_duration_since(Instant::now());
        if left.is_zero() {
            return false;
        }
        // The poll may have used up the token of a wake-up: see `tests/reactor/net.rs`.
        if !woken.1.swap(false, Ordering::AcqRel) {
            thread::park_timeout(left);
        }
    }
}

const SOON: Duration = Duration::from_secs(20);
const WHILE: Duration = Duration::from_millis(40);

fn pair() -> (UnixStream, UnixStream) {
    let (left, right) = UnixStream::pair().expect("sockets");
    left.set_nonblocking(true).expect("non-blocking");
    right.set_nonblocking(true).expect("non-blocking");
    (left, right)
}

/// The tests drop the registration before the socket.
fn register(socket: &UnixStream) -> Registration {
    // SAFETY: every test keeps the socket open until after the registration is dropped.
    unsafe { Readiness::new(reactor().clone()).register(socket.as_raw_fd()) }.expect("registered")
}

fn drain(mut socket: &UnixStream) -> usize {
    let (mut all, mut buf) = (0, [0; 1024]);
    loop {
        match socket.read(&mut buf) {
            Ok(0) => return all,
            Ok(count) => all += count,
            Err(error) if error.kind() == ErrorKind::WouldBlock => return all,
            Err(error) => panic!("{error}"),
        }
    }
}

#[test]
fn readable_comes_with_a_write_and_stays_until_cleared() {
    let (reader, mut writer) = pair();
    let registration = register(&reader);
    assert!(!completes(registration.readable(), WHILE));
    writer.write_all(b"x").expect("room");
    for _ in 0..3 {
        assert!(completes(registration.readable(), SOON));
    }
    assert_eq!(drain(&reader), 1);
    // Still set: only the caller knows that it is empty.
    assert!(completes(registration.readable(), SOON));
    registration.clear_readable();
    assert!(!completes(registration.readable(), WHILE));
    writer.write_all(b"y").expect("room");
    assert!(completes(registration.readable(), SOON));
}

#[test]
fn clearing_loses_nothing_while_data_is_left() {
    let (reader, mut writer) = pair();
    let registration = register(&reader);
    writer.write_all(b"two").expect("room");
    for _ in 0..50 {
        assert!(completes(registration.readable(), SOON));
        registration.clear_readable();
    }
    assert_eq!(drain(&reader), 3);
}

#[test]
fn a_source_that_is_ready_already_completes_the_first_wait() {
    let (reader, mut writer) = pair();
    writer.write_all(b"x").expect("room");
    let registration = register(&reader);
    assert!(completes(registration.readable(), SOON));
    assert!(completes(registration.writable(), SOON));
}

#[test]
fn writable_waits_while_the_socket_is_full() {
    let (reader, mut writer) = pair();
    let registration = register(&writer);
    let mut sent = 0;
    while let Ok(count) = writer.write(&[0; 4096]) {
        sent += count;
    }
    registration.clear_writable();
    assert!(!completes(registration.writable(), WHILE));
    let mut received = drain(&reader);
    assert!(completes(registration.writable(), SOON));
    while received < sent {
        received += drain(&reader);
    }
}

#[test]
fn both_directions_wait_at_once() {
    let (left, mut right) = pair();
    let registration = Arc::new(register(&left));
    while (&left).write(&[0; 4096]).is_ok() {}
    registration.clear_writable();
    let (reading, writing) = (registration.clone(), registration.clone());
    let read = thread::spawn(move || completes(reading.readable(), SOON));
    let write = thread::spawn(move || completes(writing.writable(), SOON));
    thread::sleep(WHILE);
    right.write_all(b"x").expect("room");
    assert!(read.join().expect("no panic"));
    drain(&right);
    assert!(write.join().expect("no panic"));
    drop(registration);
}

#[test]
fn a_closed_peer_counts_as_readable() {
    let (reader, writer) = pair();
    let registration = register(&reader);
    drop(writer);
    assert!(completes(registration.readable(), SOON));
}

#[test]
fn dropping_leaves_the_socket_open_and_free_for_another_registration() {
    let (reader, mut writer) = pair();
    for _ in 0..100 {
        drop(register(&reader));
    }
    let registration = register(&reader);
    writer.write_all(b"x").expect("room");
    assert!(completes(registration.readable(), SOON));
    drop(registration);
    assert_eq!(drain(&reader), 1);
}

/// Not only sockets: a pipe, as the reference tests use.
#[test]
fn pipes_can_be_registered() {
    fn nonblocking<T: From<OwnedFd>>(end: impl Into<OwnedFd>) -> T {
        // The call is the same for every descriptor; std has it only on sockets.
        let end = UnixStream::from(end.into());
        end.set_nonblocking(true).expect("non-blocking");
        OwnedFd::from(end).into()
    }
    let (reader, writer) = std::io::pipe().expect("a pipe");
    let (reader, mut writer): (PipeReader, PipeWriter) = (nonblocking(reader), nonblocking(writer));
    // SAFETY: both ends stay open until after the registrations are dropped, below.
    let (read, write) = unsafe {
        let readiness = Readiness::new(reactor().clone());
        (readiness.register(reader.as_raw_fd()).expect("registered"), readiness.register(writer.as_raw_fd()).expect("registered"))
    };
    assert!(!completes(read.readable(), WHILE));
    assert!(completes(write.writable(), SOON));
    // Until not even one byte fits: with less room macOS still calls the pipe writable.
    for chunk in [&[0; 4096][..], &[0]] {
        while writer.write(chunk).is_ok() {}
    }
    write.clear_writable();
    assert!(!completes(write.writable(), WHILE));
    assert!(completes(read.readable(), SOON));
    let mut buf = [0; 65536];
    while (&reader).read(&mut buf).is_ok() {}
    assert!(completes(write.writable(), SOON));
    drop((read, write));
    drop((reader, writer));
}

#[test]
fn registering_fails_once_the_shutdown_began() {
    let reactor = Reactor::new().expect("a poller");
    let (reader, _writer) = pair();
    reactor.refuse_registrations();
    // SAFETY: the socket is open for the whole call, which gives nothing back.
    assert!(unsafe { Readiness::new(reactor).register(reader.as_raw_fd()) }.is_err());
}

/// N14: an event for one direction asks again for the other. If that fails, whoever waits there hears of it.
#[cfg(target_os = "linux")]
#[test]
fn whoever_still_waits_hears_that_the_poller_failed() {
    let woken = Arc::new(Unpark(thread::current(), AtomicBool::new(false)));
    let waker = Waker::from(woken.clone());
    let mut cx = Context::from_waker(&waker);
    let own = Reactor::new().expect("a poller");
    let (kept, peer) = pair();
    let copy = kept.try_clone().expect("a copy");
    // SAFETY: against the contract, on purpose: the descriptor is closed below. Nothing but this reactor uses its number afterwards, only to
    // ask epoll, which refuses it: no other object is ever registered here.
    let registration = unsafe { Readiness::new(own.clone()).register(copy.as_raw_fd()) }.expect("registered");
    while (&kept).write(&[0; 4096]).is_ok() {}
    let (mut reading, mut writing) = (pin!(registration.readable()), pin!(registration.writable()));
    assert!(reading.as_mut().poll(&mut cx).is_pending());
    assert!(writing.as_mut().poll(&mut Context::from_waker(Waker::noop())).is_pending());
    drop(copy);
    // The copy of the socket is still in epoll, which tells that there is room again.
    drain(&peer);
    thread::spawn(move || own.run());
    let end = Instant::now() + SOON;
    while !woken.1.load(Ordering::Acquire) {
        assert!(Instant::now() < end, "it hangs");
        thread::park_timeout(WHILE);
    }
    assert!(matches!(reading.as_mut().poll(&mut cx), Poll::Ready(Err(_))));
}
