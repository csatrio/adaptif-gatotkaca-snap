//! What tokio's own tests do not reach: they need more of its API (`just test-tokio`), or know nothing of snap.

#![cfg(all(feature = "io-util", feature = "net", feature = "rt-multi-thread", feature = "sync", feature = "time"))]
#![allow(clippy::unwrap_used, reason = "in a test, a missing value is the failure")]

#[cfg(unix)]
use std::future::poll_fn;
use std::io::{self, ErrorKind};
use std::net::{Ipv4Addr, SocketAddr};
use std::pin::{Pin, pin};
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering::SeqCst};
use std::task::{Context, Poll, Wake, Waker};
use std::time::{Duration, Instant};

#[cfg(unix)]
use tokio::io::Interest;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
#[cfg(unix)]
use tokio::net::UdpSocket;
use tokio::net::{TcpListener, TcpSocket, TcpStream, lookup_host};
use tokio::runtime::{Handle, LocalRuntime, Runtime, RuntimeFlavor};
use tokio::sync::{Notify, Semaphore, mpsc, oneshot};

const LOCALHOST: SocketAddr = SocketAddr::new(std::net::IpAddr::V4(Ipv4Addr::LOCALHOST), 0);

#[derive(Default)]
struct Wakes(AtomicUsize);

impl Wake for Wakes {
    fn wake(self: Arc<Self>) {
        self.0.fetch_add(1, SeqCst);
    }
}

fn poll_with<F: Future>(future: Pin<&mut F>, wakes: &Arc<Wakes>) -> Poll<F::Output> {
    future.poll(&mut Context::from_waker(&Waker::from(wakes.clone())))
}

fn listen() -> TcpListener {
    let socket = TcpSocket::new_v4().unwrap();
    socket.set_reuseaddr(cfg!(unix)).unwrap();
    socket.bind(LOCALHOST).unwrap();
    socket.listen(16).unwrap()
}

#[cfg(unix)]
fn udp() -> UdpSocket {
    UdpSocket::from_std(std::net::UdpSocket::bind(LOCALHOST).unwrap()).unwrap()
}

// ===== sync =====

/// A permit that is granted and given up before its future knew it, while the closed receiver waits for just that one.
#[test]
fn a_reservation_given_up_after_it_was_granted_ends_the_wait_of_a_closed_receiver() {
    let (sender, mut receiver) = mpsc::channel(1);
    sender.try_send(1).unwrap();
    let wakes = Arc::<Wakes>::default();
    let mut waiting = Box::pin(sender.clone().reserve_owned());
    assert!(poll_with(waiting.as_mut(), &wakes).is_pending());
    // Makes room, which goes to the one that waits.
    assert_eq!(receiver.try_recv(), Ok(1));
    assert_eq!(wakes.0.load(SeqCst), 1);
    receiver.close();
    let wakes = Arc::<Wakes>::default();
    let mut end = Box::pin(receiver.recv());
    assert!(poll_with(end.as_mut(), &wakes).is_pending(), "the permit may still be used");
    drop(waiting);
    assert_eq!(wakes.0.load(SeqCst), 1);
    assert_eq!(poll_with(end.as_mut(), &wakes), Poll::Ready(None));
}

#[test]
fn a_permit_sends_after_the_receiver_closed_and_gives_its_room_back() {
    let (sender, mut receiver) = mpsc::channel(2);
    let runtime = LocalRuntime::new().unwrap();
    runtime.block_on(async {
        let one = sender.clone().reserve_owned().await.unwrap();
        let other = sender.clone().reserve_owned().await.unwrap();
        assert_eq!(sender.capacity(), 0);
        let released = other.release();
        assert_eq!(released.capacity(), 1);
        receiver.close();
        assert!(sender.clone().reserve_owned().await.is_err());
        drop(one.send(5));
        assert_eq!((receiver.recv().await, receiver.recv().await), (Some(5), None));
    });
}

#[test]
fn permits_go_out_in_the_order_they_are_asked_for() {
    let semaphore = Arc::new(Semaphore::new(1));
    let wakes = Arc::<Wakes>::default();
    let mut large = Box::pin(semaphore.clone().acquire_many_owned(3));
    let mut small = Box::pin(semaphore.clone().acquire_owned());
    assert!(poll_with(large.as_mut(), &wakes).is_pending());
    assert!(poll_with(small.as_mut(), &wakes).is_pending(), "there is one permit, and the first in line wants it");
    assert!(semaphore.clone().try_acquire_owned().is_err());
    // Without the one in front the next is served.
    drop(large);
    assert_eq!(wakes.0.load(SeqCst), 1);
    assert!(poll_with(small.as_mut(), &wakes).is_ready());
}

/// As quinn relies on it: the future is made under a lock, and polled after it.
#[test]
fn a_notification_to_all_reaches_a_future_that_was_not_polled_yet() {
    let notify = Notify::new();
    let before = notify.notified();
    notify.notify_waiters();
    let wakes = Arc::<Wakes>::default();
    assert!(poll_with(pin!(before), &wakes).is_ready());
    assert!(poll_with(pin!(notify.notified()), &wakes).is_pending(), "nothing is kept for later");
}

// ===== runtime =====

#[test]
fn a_runtime_says_what_it_is() {
    let runtime = Runtime::new().unwrap();
    assert_eq!(runtime.handle().runtime_flavor(), RuntimeFlavor::MultiThread);
    assert!(Handle::try_current().is_err());
    let _guard = runtime.enter();
    assert_eq!(Handle::current().id(), runtime.handle().id());
    assert_eq!(runtime.metrics().num_workers(), std::thread::available_parallelism().unwrap().get());
    let local = LocalRuntime::new().unwrap();
    assert_eq!(local.handle().runtime_flavor(), RuntimeFlavor::CurrentThread);
    assert_ne!(local.handle().id(), runtime.handle().id());
}

#[test]
fn dropping_a_runtime_waits_for_the_blocking_calls_that_run_and_the_background_shutdown_does_not() {
    let done = Arc::new(AtomicUsize::new(0));
    let started = |runtime: &Runtime| {
        let (enter, entered) = std::sync::mpsc::channel();
        let done = done.clone();
        drop(runtime.spawn_blocking(move || {
            enter.send(()).unwrap();
            std::thread::sleep(Duration::from_millis(300));
            done.fetch_add(1, SeqCst);
        }));
        entered.recv().unwrap();
    };
    let runtime = Runtime::new().unwrap();
    started(&runtime);
    drop(runtime);
    assert_eq!(done.load(SeqCst), 1);
    let runtime = Runtime::new().unwrap();
    started(&runtime);
    let before = Instant::now();
    runtime.shutdown_background();
    assert!(before.elapsed() < Duration::from_millis(200));
}

#[test]
fn local_tasks_need_not_be_send() {
    let runtime = LocalRuntime::new().unwrap();
    let shared = std::rc::Rc::new(std::cell::Cell::new(1));
    let theirs = shared.clone();
    let output = runtime.block_on(async { tokio::task::spawn_local(async move { theirs.replace(2) }).await.unwrap() });
    assert_eq!((output, shared.get()), (1, 2));
}

#[test]
#[should_panic(expected = "there is no reactor running")]
fn spawning_needs_a_runtime() {
    drop(tokio::spawn(async {}));
}

// ===== sockets =====

#[test]
fn a_connection_carries_bytes_both_ways_and_ends() {
    Runtime::new().unwrap().block_on(async {
        let listener = listen();
        let addr = listener.local_addr().unwrap();
        let client = tokio::spawn(async move {
            // The first address refuses: the second is tried.
            let closed = listen().local_addr().unwrap();
            let mut stream = TcpStream::connect(&[closed, addr][..]).await.unwrap();
            assert_eq!(stream.peer_addr().unwrap(), addr);
            stream.set_nodelay(true).unwrap();
            assert!(stream.nodelay().unwrap());
            stream.write_all(b"ping").await.unwrap();
            stream.shutdown().await.unwrap();
            let mut answer = String::new();
            stream.read_to_string(&mut answer).await.unwrap();
            answer
        });
        let (stream, _) = listener.accept().await.unwrap();
        // To std and back, as gatotkaca-web's tests do.
        let mut stream = TcpStream::from_std(stream.into_std().unwrap()).unwrap();
        let mut asked = Vec::new();
        stream.read_to_end(&mut asked).await.unwrap();
        assert_eq!(asked, b"ping");
        stream.write_all(b"pong").await.unwrap();
        drop(stream);
        assert_eq!(client.await.unwrap(), "pong");
    });
}

#[test]
fn a_socket_says_what_it_cannot_do() {
    Runtime::new().unwrap().block_on(async {
        let kind = |result: io::Result<()>| result.unwrap_err().kind();
        let socket = TcpSocket::new_v4().unwrap();
        assert_eq!(kind(socket.bind("[::1]:0".parse().unwrap())), ErrorKind::InvalidInput);
        assert_eq!(kind(socket.listen(1).map(drop)), ErrorKind::Unsupported, "no address");
        let socket = TcpSocket::new_v4().unwrap();
        socket.set_reuseaddr(!cfg!(unix)).unwrap();
        socket.bind(LOCALHOST).unwrap();
        assert_eq!(kind(socket.listen(1).map(drop)), ErrorKind::Unsupported, "not std's SO_REUSEADDR");
        assert_eq!(kind(TcpStream::connect(&[][..]).await.map(drop)), ErrorKind::InvalidInput);
    });
}

#[cfg(unix)]
/// The way quinn reads: ready, try, and `WouldBlock` ends the readiness.
#[test]
fn a_datagram_socket_is_ready_until_an_operation_would_block() {
    Runtime::new().unwrap().block_on(async {
        let (left, right) = (udp(), udp());
        let to = left.local_addr().unwrap();
        let mut buf = [0; 16];
        let mut receive = || {
            let socket = std::os::fd::AsFd::as_fd(&left).try_clone_to_owned().map(std::net::UdpSocket::from).unwrap();
            left.try_io(Interest::READABLE, || socket.recv(&mut buf))
        };
        assert_eq!(receive().unwrap_err().kind(), ErrorKind::WouldBlock);
        let wakes = Arc::<Wakes>::default();
        let mut ready = pin!(poll_fn(|cx| left.poll_recv_ready(cx)));
        assert!(poll_with(ready.as_mut(), &wakes).is_pending());
        for round in 0..50 {
            right.writable().await.unwrap();
            assert_eq!(right.send_to(&[round; 3], to).await.unwrap(), 3);
            loop {
                ready.as_mut().await.unwrap();
                match receive() {
                    Err(error) => assert_eq!(error.kind(), ErrorKind::WouldBlock),
                    received => break assert_eq!(received.unwrap(), 3),
                }
            }
        }
    });
}

#[test]
fn names_and_literals_are_looked_up() {
    Runtime::new().unwrap().block_on(async {
        let literal: Vec<_> = lookup_host(("127.0.0.1".to_owned(), 80)).await.unwrap().collect();
        assert_eq!(literal, [SocketAddr::from((Ipv4Addr::LOCALHOST, 80))]);
        for host in ["localhost:81", "127.0.0.1:81"] {
            assert!(lookup_host(host).await.unwrap().any(|addr| addr.ip().is_loopback() && addr.port() == 81));
        }
        assert!(lookup_host("no port").await.is_err());
    });
}

// ===== time =====

#[test]
fn a_sleep_can_be_set_again_after_it_completed() {
    Runtime::new().unwrap().block_on(async {
        let (sent, received) = oneshot::channel();
        let start = Instant::now();
        let mut sleep = pin!(tokio::time::sleep(Duration::from_millis(5)));
        sleep.as_mut().await;
        assert!(sleep.is_elapsed());
        sleep.as_mut().reset(tokio::time::Instant::now() + Duration::from_millis(20));
        assert!(!sleep.is_elapsed());
        sleep.as_mut().await;
        assert!(start.elapsed() >= Duration::from_millis(25));
        assert!(tokio::time::timeout(Duration::from_millis(5), received).await.is_err());
        assert!(sent.send(()).is_err());
    });
}
