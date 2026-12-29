//! What tokio's own tests do not reach: they need more of its API (`just test-tokio`), or know nothing of snap.

#![cfg(all(feature = "io-util", feature = "net", feature = "rt-multi-thread", feature = "sync", feature = "time"))]
#![allow(clippy::unwrap_used, reason = "in a test, a missing value is the failure")]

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
use tokio::net::{TcpListener, TcpSocket, TcpStream, UdpSocket, lookup_host};
use tokio::runtime::{Handle, LocalRuntime, Runtime, RuntimeFlavor};
use tokio::sync::{Notify, Semaphore, mpsc, oneshot, watch};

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

fn udp() -> UdpSocket {
    UdpSocket::from_std(std::net::UdpSocket::bind(LOCALHOST).unwrap()).unwrap()
}

// ===== sync =====

/// Panics when it is woken, or only when it goes.
struct Panics {
    on_wake: bool,
}

impl Wake for Panics {
    fn wake(self: Arc<Self>) {
        assert!(!self.on_wake, "on purpose, woken");
    }
}

impl Drop for Panics {
    fn drop(&mut self) {
        assert!(self.on_wake, "on purpose, dropped");
    }
}

/// One that waits first, with a waker that panics, and one behind it.
fn wait_behind_one_that_panics<F: Future>(on_wake: bool, mut waits: impl FnMut() -> F) -> (Pin<Box<F>>, Pin<Box<F>>, Arc<Wakes>) {
    let (mut first, mut second) = (Box::pin(waits()), Box::pin(waits()));
    let wakes = Arc::<Wakes>::default();
    assert!(first.as_mut().poll(&mut Context::from_waker(&Waker::from(Arc::new(Panics { on_wake })))).is_pending());
    assert!(poll_with(second.as_mut(), &wakes).is_pending());
    (first, second, wakes)
}

/// Whether the panic comes back to the one who wakes is not what this is about.
fn whatever_it_does(wakes: impl FnOnce()) {
    drop(std::panic::catch_unwind(std::panic::AssertUnwindSafe(wakes)));
}

#[test]
fn a_waker_that_panics_keeps_nobody_from_being_woken() {
    let semaphore = Arc::new(Semaphore::new(0));
    let (_first, mut second, wakes) = wait_behind_one_that_panics(true, || semaphore.clone().acquire_owned());
    whatever_it_does(|| semaphore.add_permits(2));
    assert_eq!(wakes.0.load(SeqCst), 1, "permits");
    assert!(poll_with(second.as_mut(), &wakes).is_ready());

    let semaphore = Arc::new(Semaphore::new(0));
    let (_first, _second, wakes) = wait_behind_one_that_panics(true, || semaphore.clone().acquire_owned());
    whatever_it_does(|| semaphore.close());
    assert_eq!(wakes.0.load(SeqCst), 1, "the end of a semaphore");

    let notify = Notify::new();
    let (_first, _second, wakes) = wait_behind_one_that_panics(true, || notify.notified());
    whatever_it_does(|| notify.notify_waiters());
    assert_eq!(wakes.0.load(SeqCst), 1, "a notification to all");
}

/// The first wants more than there is, and leaves: what is there is for the next.
#[test]
fn a_waker_that_panics_when_it_goes_keeps_no_permit_from_the_next() {
    let semaphore = Arc::new(Semaphore::new(1));
    let mut wants = [2, 1].into_iter();
    let (first, _second, wakes) = wait_behind_one_that_panics(false, || semaphore.clone().acquire_many_owned(wants.next().unwrap()));
    whatever_it_does(|| drop(first));
    assert_eq!(wakes.0.load(SeqCst), 1);
}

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
    let mut end = pin!(receiver.recv());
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
    let mut small = pin!(semaphore.clone().acquire_owned());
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

// ===== macros: tokio's own tests of them run too, but not of this flavour =====

#[cfg(feature = "macros")]
#[tokio::test(flavor = "local")]
async fn a_test_of_the_local_flavour_spawns_what_is_not_send() {
    let shared = std::rc::Rc::new(3);
    let theirs = shared.clone();
    let task = tokio::task::spawn_local(async move { *theirs });
    let limit = tokio::time::sleep(Duration::from_secs(5));
    let output = tokio::select! {
        output = task => output.unwrap(),
        () = limit => panic!("the task did not run"),
    };
    assert_eq!(output, *shared);
}

#[test]
#[should_panic(expected = "multi_thread is not supported for LocalRuntime")]
fn a_local_runtime_has_no_pool() {
    drop(tokio::runtime::Builder::new_multi_thread().build_local(tokio::runtime::LocalOptions::default()));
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

/// Into memory that was never written, as `hyper` does, and only as far as something came.
#[test]
fn a_socket_reads_into_memory_that_is_not_initialized() {
    Runtime::new().unwrap().block_on(async {
        let listener = listen();
        let mut client = TcpStream::connect(listener.local_addr().unwrap()).await.unwrap();
        let (mut server, _) = listener.accept().await.unwrap();
        client.write_all(b"abc").await.unwrap();
        let mut memory = Vec::<u8>::with_capacity(1000);
        let mut buf = tokio::io::ReadBuf::uninit(&mut memory.spare_capacity_mut()[..1000]);
        buf.put_slice(b"old ");
        poll_fn(|cx| tokio::io::AsyncRead::poll_read(Pin::new(&mut server), cx, &mut buf)).await.unwrap();
        assert_eq!((buf.filled(), buf.initialized().len(), buf.remaining()), (&b"old abc"[..], 7, 993));

        let (left, right) = (udp(), udp());
        let mut datagrams = b"old ".to_vec();
        datagrams.reserve(100);
        let place = datagrams.as_ptr();
        left.send_to(b"abc", right.local_addr().unwrap()).await.unwrap();
        assert_eq!(right.recv_buf_from(&mut datagrams).await.unwrap(), (3, left.local_addr().unwrap()));
        right.connect(left.local_addr().unwrap()).await.unwrap();
        left.send_to(b"de", right.local_addr().unwrap()).await.unwrap();
        assert_eq!(right.recv_buf(&mut datagrams).await.unwrap(), 2);
        assert_eq!((&datagrams[..], datagrams.as_ptr()), (&b"old abcde"[..], place));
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

// ===== what reqwest needs =====

#[test]
fn a_watched_value_changes_until_the_sender_is_gone() {
    let (sender, mut receiver) = watch::channel(0);
    let mut late = receiver.clone();
    let wakes = Arc::<Wakes>::default();
    let mut wait = Box::pin(receiver.changed());
    assert!(poll_with(wait.as_mut(), &wakes).is_pending());
    assert_eq!((sender.send_replace(1), sender.send_replace(2)), (0, 1));
    assert_eq!(wakes.0.load(SeqCst), 1);
    assert!(matches!(poll_with(wait.as_mut(), &wakes), Poll::Ready(Ok(()))));
    drop(wait);
    assert_eq!(*receiver.borrow(), 2);
    let mut wait = Box::pin(receiver.changed());
    assert!(poll_with(wait.as_mut(), &wakes).is_pending(), "two values, seen as one");
    drop(sender);
    assert!(matches!(poll_with(wait.as_mut(), &wakes), Poll::Ready(Err(_))));
    assert!(matches!(poll_with(pin!(late.changed()), &wakes), Poll::Ready(Ok(()))), "the last value is seen first");
    assert!(matches!(poll_with(pin!(late.changed()), &wakes), Poll::Ready(Err(_))));
    assert_eq!(*late.borrow(), 2);
}

#[cfg(unix)]
#[test]
fn a_socket_of_the_caller_is_connected_with_its_options() {
    Runtime::new().unwrap().block_on(async {
        // std has no socket that is not connected.
        let opened = || {
            use std::os::fd::{FromRawFd, OwnedFd};
            // SAFETY: plain values.
            let raw = unsafe { libc::socket(libc::AF_INET, libc::SOCK_STREAM, 0) };
            assert_ne!(raw, -1);
            // SAFETY: a new socket that nobody else has.
            std::net::TcpStream::from(unsafe { OwnedFd::from_raw_fd(raw) })
        };
        let option = |socket: &std::net::TcpStream, name| {
            use std::os::fd::AsRawFd;
            let mut value: libc::c_int = 0;
            let mut len = size_of::<libc::c_int>() as libc::socklen_t;
            // SAFETY: an open socket, a pointer to a live integer, and its size.
            let result = unsafe { libc::getsockopt(socket.as_raw_fd(), libc::SOL_SOCKET, name, (&raw mut value).cast(), &raw mut len) };
            assert_eq!(result, 0);
            value
        };
        let listener = listen();
        let kept = opened();
        let socket = TcpSocket::from_std_stream(kept.try_clone().unwrap());
        socket.set_reuseaddr(true).unwrap();
        socket.set_send_buffer_size(20_000).unwrap();
        socket.set_recv_buffer_size(20_000).unwrap();
        assert_ne!(option(&kept, libc::SO_REUSEADDR), 0);
        for size in [option(&kept, libc::SO_SNDBUF), option(&kept, libc::SO_RCVBUF)] {
            // Linux doubles what it is given.
            assert!([20_000, 40_000].contains(&size));
        }
        assert_eq!(socket.bind(LOCALHOST).unwrap_err().kind(), ErrorKind::Unsupported);
        let mut stream = socket.connect(listener.local_addr().unwrap()).await.unwrap();
        let (mut peer, _) = listener.accept().await.unwrap();
        stream.write_all(b"ping").await.unwrap();
        let mut buf = [0; 4];
        peer.read_exact(&mut buf).await.unwrap();
        assert_eq!(&buf, b"ping");

        let closed = std::net::TcpListener::bind(LOCALHOST).unwrap().local_addr().unwrap();
        let error = TcpSocket::from_std_stream(opened()).connect(closed).await.unwrap_err();
        assert_eq!(error.kind(), ErrorKind::ConnectionRefused);
        let error = TcpSocket::new_v4().unwrap().connect(closed).await.unwrap_err();
        assert_eq!(error.kind(), ErrorKind::ConnectionRefused);
    });
}

#[cfg(unix)]
#[test]
fn a_unix_socket_is_connected_by_its_path() {
    Runtime::new().unwrap().block_on(async {
        let path = std::env::temp_dir().join(format!("snap-shim-{}.sock", std::process::id()));
        let addr = std::os::unix::net::SocketAddr::from_pathname(&path).unwrap();
        let listener = tokio::net::UnixListener::bind_addr(&addr.into()).unwrap();
        let mut stream = tokio::net::UnixStream::connect(&path).await.unwrap();
        listener.accept().await.unwrap().0.write_all(b"ok").await.unwrap();
        let mut read = String::new();
        stream.read_to_string(&mut read).await.unwrap();
        assert_eq!(read, "ok");
        std::fs::remove_file(path).unwrap();
    });
}

#[cfg(feature = "fs")]
#[test]
fn a_file_is_read_to_its_end_also_after_a_read_was_dropped() {
    let runtime = tokio::runtime::Builder::new_multi_thread().max_blocking_threads(1).build().unwrap();
    runtime.block_on(async {
        let path = std::env::temp_dir().join(format!("snap-shim-{}.file", std::process::id()));
        let bytes: Vec<u8> = (0..100_000_u32).map(|n| (n % 251) as u8).collect();
        std::fs::write(&path, &bytes).unwrap();
        let mut file = tokio::fs::File::open(&path).await.unwrap();
        assert_eq!(file.metadata().await.unwrap().len(), 100_000);
        // The one blocking thread is busy, so the read cannot be done by the time of its first poll.
        let (release, held) = std::sync::mpsc::channel::<()>();
        let holder = tokio::task::spawn_blocking(move || held.recv());
        let mut buf = [0; 1000];
        assert!(poll_with(pin!(file.read(&mut buf)), &Arc::default()).is_pending());
        drop(release);
        assert!(holder.await.unwrap().is_err());
        // Its bytes go to the next read, which has less room.
        let mut read = vec![0; 300];
        file.read_exact(&mut read).await.unwrap();
        file.read_to_end(&mut read).await.unwrap();
        assert!(read == bytes);
        assert_eq!(file.read(&mut buf).await.unwrap(), 0);
        std::fs::remove_file(&path).unwrap();
        assert_eq!(tokio::fs::File::open(&path).await.unwrap_err().kind(), ErrorKind::NotFound);
    });
}

// ===== what `salvo` and its dependencies need =====

#[cfg(unix)]
#[tokio::test]
async fn a_unix_listener_can_be_polled() {
    let path = std::env::temp_dir().join(format!("snap-shim-{}.poll", std::process::id()));
    let listener = tokio::net::UnixListener::bind(&path).unwrap();
    let wakes = Arc::<Wakes>::default();
    assert!(poll_with(pin!(poll_fn(|cx| listener.poll_accept(cx))), &wakes).is_pending());
    let (client, server) = tokio::join!(tokio::net::UnixStream::connect(&path), poll_fn(|cx| listener.poll_accept(cx)));
    let ((mut server, _), mut client) = (server.unwrap(), client.unwrap());
    client.write_all(b"hello").await.unwrap();
    let mut heard = [0; 5];
    server.read_exact(&mut heard).await.unwrap();
    assert_eq!(&heard, b"hello");
    std::fs::remove_file(&path).unwrap();
}

#[tokio::test]
async fn a_new_tcp_socket_connects_unless_it_has_an_address() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let socket = TcpSocket::new_v4().unwrap();
    socket.set_nodelay(true).unwrap();
    let (stream, accepted) = tokio::join!(socket.connect(addr), listener.accept());
    let stream = stream.unwrap();
    assert!(stream.nodelay().unwrap());
    assert_eq!(stream.local_addr().unwrap(), accepted.unwrap().1);
    let bound = TcpSocket::new_v4().unwrap();
    bound.bind(LOCALHOST).unwrap();
    assert_eq!(bound.connect(addr).await.unwrap_err().kind(), ErrorKind::Unsupported);
}

#[tokio::test]
async fn datagrams_can_be_polled_with_their_addresses() {
    let (one, two) = (UdpSocket::bind("127.0.0.1:0").await.unwrap(), udp());
    let (mut room, wakes) = ([0; 10], Arc::<Wakes>::default());
    assert!(poll_with(pin!(poll_fn(|cx| two.poll_recv_from(cx, &mut tokio::io::ReadBuf::new(&mut [0; 1])))), &wakes).is_pending());
    assert_eq!(poll_fn(|cx| one.poll_send_to(cx, b"hello", two.local_addr().unwrap())).await.unwrap(), 5);
    let mut buf = tokio::io::ReadBuf::new(&mut room);
    let sender = poll_fn(|cx| two.poll_recv_from(cx, &mut buf)).await.unwrap();
    assert_eq!((sender, buf.filled()), (one.local_addr().unwrap(), &b"hello"[..]));
}

#[test]
fn a_blocking_call_of_a_lock_is_refused_on_a_worker_and_works_elsewhere() {
    let runtime = Runtime::new().unwrap();
    let lock = Arc::new(tokio::sync::Mutex::new(1));
    let theirs = lock.clone();
    assert!(runtime.block_on(runtime.spawn(async move { *theirs.blocking_lock() })).unwrap_err().is_panic());
    let theirs = lock.clone();
    assert_eq!(runtime.block_on(runtime.spawn_blocking(move || *theirs.blocking_lock())).unwrap(), 1);
    let theirs = lock.clone();
    assert_eq!(runtime.block_on(runtime.spawn(async move { tokio::task::block_in_place(|| *theirs.blocking_lock()) })).unwrap(), 1);
    assert_eq!(*lock.blocking_lock(), 1);
}

#[test]
fn a_join_set_cancels_its_tasks_when_it_goes_and_gives_their_outputs_as_they_end() {
    let runtime = Runtime::new().unwrap();
    runtime.block_on(async {
        let mut set = tokio::task::JoinSet::new();
        for number in [30, 1, 15] {
            set.spawn(async move {
                tokio::time::sleep(Duration::from_millis(number * 4)).await;
                number
            });
        }
        assert_eq!(set.join_all().await, [1, 15, 30]);
        let held = Arc::new(());
        let mut set = tokio::task::JoinSet::new();
        let theirs = held.clone();
        set.spawn(async move {
            std::future::pending::<()>().await;
            drop(theirs);
        });
        assert!(set.try_join_next().is_none());
        drop(set);
        let limit = Instant::now() + Duration::from_secs(5);
        while Arc::strong_count(&held) > 1 {
            assert!(Instant::now() < limit, "the task was not cancelled");
            tokio::task::yield_now().await;
        }
    });
}

#[cfg(feature = "fs")]
#[test]
fn a_file_has_what_it_took_however_the_runtime_ends_before_it_was_written() {
    let path = std::env::temp_dir().join(format!("snap-shim-{}.write", std::process::id()));
    let ends: [fn(Runtime); 3] = [drop, Runtime::shutdown_background, |runtime| runtime.shutdown_timeout(Duration::from_millis(1))];
    for end in ends {
        for mut builder in [tokio::runtime::Builder::new_multi_thread(), tokio::runtime::Builder::new_current_thread()] {
            let runtime = builder.max_blocking_threads(1).build().unwrap();
            runtime.block_on(async {
                let mut file = tokio::fs::File::create(&path).await.unwrap();
                // The one blocking thread is busy, so the write waits in the queue, and nobody flushes it.
                let (started, busy) = std::sync::mpsc::channel();
                drop(tokio::task::spawn_blocking(move || {
                    started.send(()).unwrap();
                    std::thread::sleep(Duration::from_millis(50));
                }));
                busy.recv().unwrap();
                file.write_all(&[7; 100_000]).await.unwrap();
            });
            end(runtime);
            // One that does not wait may leave it to the blocking thread.
            let limit = Instant::now() + Duration::from_secs(5);
            while std::fs::read(&path).unwrap() != [7; 100_000] {
                assert!(Instant::now() < limit, "the write is lost");
                std::thread::sleep(Duration::from_millis(1));
            }
            std::fs::remove_file(&path).unwrap();
        }
    }
}
