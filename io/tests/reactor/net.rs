//! Sockets on a reactor. The first part is async-io's `tests/async.rs`, with std streams driven through `Async` and shorter waits; the second
//! has one test for each networking row of `PARITY.md`.
#![allow(clippy::expect_used, reason = "in a test, a missing value is the failure")]

use std::future::{Future, poll_fn};
use std::io::{self, Read, Write};
use std::net::{Shutdown, SocketAddr, TcpListener, TcpStream, UdpSocket};
use std::pin::pin;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, OnceLock, mpsc};
use std::task::{Context, Poll, Wake, Waker};
use std::thread;
use std::time::{Duration, Instant};

use adaptif_gatotkaca_snap_contracts::socket::SocketOptions;
use adaptif_gatotkaca_snap_io::{Async, Reactor, Socket, bind_tcp};

const TEXT: &[u8] = b"Lorem ipsum dolor sit amet, consectetur adipiscing elit.";
/// The longest a test waits. Only a failure takes it.
const PATIENCE: Duration = Duration::from_secs(20);

/// The reactor of the tests that do not stop it.
fn reactor() -> &'static Arc<Reactor> {
    static REACTOR: OnceLock<Arc<Reactor>> = OnceLock::new();
    REACTOR.get_or_init(|| {
        let reactor = Reactor::new().expect("a poller");
        let running = reactor.clone();
        thread::spawn(move || running.run());
        reactor
    })
}

struct Parked(thread::Thread, AtomicBool);

impl Wake for Parked {
    fn wake(self: Arc<Self>) {
        self.1.store(true, Ordering::Release);
        self.0.unpark();
    }
}

/// Drives one future, and fails instead of hanging.
fn block_on<F: Future>(future: F) -> F::Output {
    let parked = Arc::new(Parked(thread::current(), AtomicBool::new(true)));
    let waker = Waker::from(parked.clone());
    let mut future = pin!(future);
    let end = Instant::now() + PATIENCE;
    loop {
        if parked.1.swap(false, Ordering::AcqRel)
            && let Poll::Ready(output) = future.as_mut().poll(&mut Context::from_waker(&waker))
        {
            return output;
        }
        let left = end.saturating_duration_since(Instant::now());
        assert!(!left.is_zero(), "it hangs");
        // Looked at again right before parking: what the poll calls may have used up the token of a wake-up that came during it. std's
        // `RwLock` parks the thread on some systems, and the poller has one.
        if !parked.1.load(Ordering::Acquire) {
            thread::park_timeout(left);
        }
    }
}

fn spawn<T: Send + 'static>(future: impl Future<Output = T> + Send + 'static) -> thread::JoinHandle<T> {
    thread::spawn(move || block_on(future))
}

/// Both at once.
async fn both<A: Future, B: Future>(a: A, b: B) -> (A::Output, B::Output) {
    let (mut a, mut b) = (pin!(a), pin!(b));
    let (mut left, mut right) = (None, None);
    poll_fn(|cx| {
        if left.is_none()
            && let Poll::Ready(output) = a.as_mut().poll(cx)
        {
            left = Some(output);
        }
        if right.is_none()
            && let Poll::Ready(output) = b.as_mut().poll(cx)
        {
            right = Some(output);
        }
        if left.is_some() && right.is_some() { Poll::Ready(()) } else { Poll::Pending }
    })
    .await;
    (left.expect("done"), right.expect("done"))
}

async fn read<T: Socket>(stream: &Async<T>, buf: &mut [u8]) -> io::Result<usize>
where
    for<'a> &'a T: Read,
{
    stream.read_with(|mut stream| stream.read(buf)).await
}

async fn write_all<T: Socket>(stream: &Async<T>, mut bytes: &[u8]) -> io::Result<()>
where
    for<'a> &'a T: Write,
{
    while !bytes.is_empty() {
        let count = stream.write_with(|mut stream| stream.write(bytes)).await?;
        bytes = &bytes[count..];
    }
    Ok(())
}

async fn read_to_end<T: Socket>(stream: &Async<T>) -> io::Result<Vec<u8>>
where
    for<'a> &'a T: Read,
{
    let (mut all, mut buf) = (Vec::new(), [0; 4096]);
    loop {
        match read(stream, &mut buf).await? {
            0 => return Ok(all),
            count => all.extend_from_slice(&buf[..count]),
        }
    }
}

fn listener() -> io::Result<(Async<TcpListener>, SocketAddr)> {
    let listener = bind_tcp(reactor(), ([127, 0, 0, 1], 0).into(), &SocketOptions::new(), None)?;
    let addr = listener.get_ref().local_addr()?;
    Ok((listener, addr))
}

fn pair() -> io::Result<(Async<TcpStream>, Async<TcpStream>)> {
    let (listener, addr) = listener()?;
    let (client, server) = block_on(both(Async::<TcpStream>::connect(reactor(), addr), listener.accept()));
    Ok((client?, server?.0))
}

fn udp() -> io::Result<(Async<UdpSocket>, SocketAddr)> {
    let socket = Async::new(reactor(), UdpSocket::bind(("127.0.0.1", 0))?)?;
    let addr = socket.get_ref().local_addr()?;
    Ok((socket, addr))
}

// ===== async-io's tests =====

#[test]
fn tcp_connect() -> io::Result<()> {
    let (listener, addr) = listener()?;
    let accepting = spawn(async move { listener.accept().await });
    let client = block_on(Async::<TcpStream>::connect(reactor(), addr))?;
    let (server, peer) = accepting.join().expect("no panic")?;
    assert_eq!(server.get_ref().peer_addr()?, client.get_ref().local_addr()?);
    assert_eq!(client.get_ref().peer_addr()?, server.get_ref().local_addr()?);
    assert_eq!(peer, client.get_ref().local_addr()?);
    // The listener is closed now.
    let error = block_on(Async::<TcpStream>::connect(reactor(), addr)).expect_err("nobody listens");
    assert_eq!(error.kind(), io::ErrorKind::ConnectionRefused);
    Ok(())
}

#[test]
fn tcp_peek_read() -> io::Result<()> {
    let (client, server) = pair()?;
    block_on(async {
        write_all(&client, TEXT).await?;
        let mut buf = [0; 1024];
        let count = server.read_with(|stream| stream.peek(&mut buf)).await?;
        assert_eq!(&buf[..count], TEXT);
        let count = read(&server, &mut buf).await?;
        assert_eq!(&buf[..count], TEXT);
        Ok(())
    })
}

#[test]
fn tcp_reader_hangup() -> io::Result<()> {
    let (client, server) = pair()?;
    let hanging_up = thread::spawn(move || {
        thread::sleep(Duration::from_millis(50));
        drop(server);
    });
    block_on(async { while write_all(&client, &[7; 4096]).await.is_ok() {} });
    hanging_up.join().expect("no panic");
    Ok(())
}

#[test]
fn tcp_writer_hangup() -> io::Result<()> {
    let (client, server) = pair()?;
    let hanging_up = thread::spawn(move || {
        thread::sleep(Duration::from_millis(50));
        drop(server);
    });
    assert!(block_on(read_to_end(&client))?.is_empty());
    hanging_up.join().expect("no panic");
    Ok(())
}

#[test]
fn udp_send_recv() -> io::Result<()> {
    let (first, first_addr) = udp()?;
    let (second, second_addr) = udp()?;
    first.get_ref().connect(second_addr)?;
    block_on(async {
        let mut buf = [0; 1024];
        first.write_with(|socket| socket.send(TEXT)).await?;
        let count = second.read_with(|socket| socket.peek(&mut buf)).await?;
        assert_eq!(&buf[..count], TEXT);
        let count = second.read_with(|socket| socket.recv(&mut buf)).await?;
        assert_eq!(&buf[..count], TEXT);
        second.write_with(|socket| socket.send_to(TEXT, first_addr)).await?;
        let (count, from) = first.read_with(|socket| socket.recv_from(&mut buf)).await?;
        assert_eq!((&buf[..count], from), (TEXT, second_addr));
        Ok(())
    })
}

/// The sender's address over IPv6. Over IPv4 it is in the library's `tests/runtime/snap.rs`, with datagrams that are cut.
#[cfg(windows)]
#[test]
fn a_datagram_that_is_cut_has_its_sender_over_ipv6() -> io::Result<()> {
    use adaptif_gatotkaca_snap_io::recv_from_cut;
    let (first, second) = (UdpSocket::bind("[::1]:0")?, UdpSocket::bind("[::1]:0")?);
    let second = Async::new(reactor(), second)?;
    let mut buf = [0; 10];
    assert_eq!(recv_from_cut(second.get_ref(), &mut &mut buf[..]).map_err(|error| error.kind()), Err(io::ErrorKind::WouldBlock));
    first.send_to(TEXT, second.get_ref().local_addr()?)?;
    let (count, from) = block_on(second.read_with(|socket| recv_from_cut(socket, &mut &mut buf[..])))?;
    assert_eq!((count, from), (10, first.local_addr()?));
    assert_eq!(buf, TEXT[..10]);
    Ok(())
}

/// Reads and writes that both wait on one socket: an event for one of them must not lose the other.
#[test]
fn tcp_duplex() -> io::Result<()> {
    const CHUNKS: usize = 4096;
    async fn write_chunks(stream: Arc<Async<TcpStream>>) -> io::Result<()> {
        for _ in 0..CHUNKS {
            write_all(&stream, &[0; 4096]).await?;
        }
        stream.get_ref().shutdown(Shutdown::Write)
    }
    let (first, second) = pair()?;
    let (first, second) = (Arc::new(first), Arc::new(second));
    let reading_first = spawn({
        let stream = first.clone();
        async move { read_to_end(&stream).await }
    });
    let writing_first = spawn(write_chunks(first));
    // Until both wait.
    thread::sleep(Duration::from_millis(5));
    let reading_second = spawn({
        let stream = second.clone();
        async move { read_to_end(&stream).await }
    });
    writing_first.join().expect("no panic")?;
    assert_eq!(reading_second.join().expect("no panic")?.len(), CHUNKS * 4096);
    spawn(write_chunks(second)).join().expect("no panic")?;
    assert_eq!(reading_first.join().expect("no panic")?.len(), CHUNKS * 4096);
    Ok(())
}

#[test]
fn shutdown() -> io::Result<()> {
    let (writer, reader) = pair()?;
    let (all, closed) = block_on(both(read_to_end(&reader), async { writer.get_ref().shutdown(Shutdown::Write) }));
    closed?;
    assert!(all?.is_empty());
    Ok(())
}

#[cfg(unix)]
#[test]
fn a_socket_can_be_registered_once_and_the_attempt_does_no_harm() -> io::Result<()> {
    use adaptif_gatotkaca_runtime::readiness::GatotkacaReadiness;
    use adaptif_gatotkaca_snap_io::Readiness;
    use std::os::fd::AsRawFd;
    let (listener, addr) = listener()?;
    // SAFETY: the descriptor stays open for the whole call, and a registration it might give is dropped at once.
    assert!(unsafe { Readiness::new(reactor().clone()).register(listener.get_ref().as_raw_fd()) }.is_err());
    let client = block_on(Async::<TcpStream>::connect(reactor(), addr))?;
    block_on(write_all(&client, TEXT))?;
    client.get_ref().shutdown(Shutdown::Write)?;
    let server = block_on(listener.accept())?.0;
    assert_eq!(block_on(read_to_end(&server))?, TEXT);
    Ok(())
}

#[cfg(unix)]
mod uds {
    use std::os::unix::net::{SocketAddr, UnixDatagram, UnixListener, UnixStream};
    use std::path::PathBuf;

    use super::*;

    /// A directory of its own, removed at the end.
    struct Dir(PathBuf);

    impl Dir {
        fn new(name: &str) -> Self {
            let path = std::env::temp_dir().join(format!("snap-io-{name}-{}", std::process::id()));
            let _ = std::fs::remove_dir_all(&path);
            std::fs::create_dir(&path).expect("a directory");
            Self(path)
        }

        fn addr(&self) -> SocketAddr {
            SocketAddr::from_pathname(self.0.join("s")).expect("a short path")
        }
    }

    impl Drop for Dir {
        fn drop(&mut self) {
            let _ = std::fs::remove_dir_all(&self.0);
        }
    }

    #[test]
    fn uds_connect() -> io::Result<()> {
        let dir = Dir::new("connect");
        let addr = dir.addr();
        let listener = Async::new(reactor(), UnixListener::bind_addr(&addr)?)?;
        let accepting = spawn(async move { listener.accept().await });
        let client = block_on(Async::<UnixStream>::connect(reactor(), &addr))?;
        let server = accepting.join().expect("no panic")?.0;
        assert_eq!(client.get_ref().peer_addr()?.as_pathname(), addr.as_pathname());
        assert!(server.get_ref().peer_addr()?.is_unnamed());
        block_on(write_all(&client, TEXT))?;
        drop(client);
        assert_eq!(block_on(read_to_end(&server))?, TEXT);
        let error = block_on(Async::<UnixStream>::connect(reactor(), &addr)).expect_err("nobody listens");
        assert_eq!(error.kind(), io::ErrorKind::ConnectionRefused);
        let gone = SocketAddr::from_pathname(dir.0.join("none"))?;
        assert_eq!(block_on(Async::<UnixStream>::connect(reactor(), &gone)).expect_err("no file").kind(), io::ErrorKind::NotFound);
        Ok(())
    }

    #[test]
    fn uds_datagrams() -> io::Result<()> {
        let dir = Dir::new("datagram");
        let addr = dir.addr();
        let named = Async::new(reactor(), UnixDatagram::bind_addr(&addr)?)?;
        let unnamed = Async::new(reactor(), UnixDatagram::unbound()?)?;
        block_on(async {
            let mut buf = [0; 1024];
            unnamed.write_with(|socket| socket.send_to_addr(TEXT, &addr)).await?;
            let (count, from) = named.read_with(|socket| socket.recv_from(&mut buf)).await?;
            assert_eq!(&buf[..count], TEXT);
            assert!(from.is_unnamed());
            Ok(())
        })
    }

    #[test]
    fn uds_hangups() -> io::Result<()> {
        for writes in [false, true] {
            let (first, second) = UnixStream::pair()?;
            let (first, second) = (Async::new(reactor(), first)?, Async::new(reactor(), second)?);
            let hanging_up = thread::spawn(move || {
                thread::sleep(Duration::from_millis(30));
                drop(first);
            });
            if writes {
                block_on(async { while write_all(&second, &[1; 4096]).await.is_ok() {} });
            } else {
                assert!(block_on(read_to_end(&second))?.is_empty());
            }
            hanging_up.join().expect("no panic");
        }
        Ok(())
    }

    #[test]
    fn peer_credentials_are_this_process() -> io::Result<()> {
        let (first, _second) = UnixStream::pair()?;
        let peer = adaptif_gatotkaca_snap_io::peer_credentials(&first)?;
        assert_eq!(peer.uid, std::os::unix::fs::MetadataExt::uid(&std::fs::metadata(std::env::current_exe()?)?));
        if cfg!(any(target_os = "linux", target_os = "macos")) {
            assert_eq!(peer.pid, Some(std::process::id() as i32));
        }
        Ok(())
    }
}

// ===== the rows of PARITY.md =====

/// N6, R4: every `Ready` keeps its own waker.
#[test]
fn several_tasks_may_wait_for_one_direction() -> io::Result<()> {
    let (client, server) = pair()?;
    let server = Arc::new(server);
    let waiting: Vec<_> = (0..4)
        .map(|_| {
            let ready = server.readable();
            spawn(ready)
        })
        .collect();
    thread::sleep(Duration::from_millis(20));
    block_on(write_all(&client, TEXT))?;
    for waiting in waiting {
        waiting.join().expect("no panic")?;
    }
    Ok(())
}

/// R4: `poll_readable` keeps the last waker, and wakes the one it replaces.
#[test]
fn poll_readable_keeps_the_last_waker_and_wakes_the_one_before() -> io::Result<()> {
    struct Count(AtomicUsize);
    impl Wake for Count {
        fn wake(self: Arc<Self>) {
            self.0.fetch_add(1, Ordering::SeqCst);
        }
    }
    let (client, server) = pair()?;
    let counts = [Arc::new(Count(AtomicUsize::new(0))), Arc::new(Count(AtomicUsize::new(0)))];
    let wakers = counts.clone().map(Waker::from);
    assert!(server.poll_readable(&mut Context::from_waker(&wakers[0])).is_pending());
    assert!(server.poll_readable(&mut Context::from_waker(&wakers[0])).is_pending());
    assert_eq!(counts[0].0.load(Ordering::SeqCst), 0);
    assert!(server.poll_readable(&mut Context::from_waker(&wakers[1])).is_pending());
    assert_eq!(counts[0].0.load(Ordering::SeqCst), 1);
    block_on(write_all(&client, TEXT))?;
    let start = Instant::now();
    while counts[1].0.load(Ordering::SeqCst) == 0 {
        assert!(start.elapsed() < PATIENCE);
        thread::yield_now();
    }
    assert_eq!(counts[0].0.load(Ordering::SeqCst), 1);
    Ok(())
}

/// N5: a dropped `accept` takes no connection with it.
#[test]
fn accept_may_be_dropped() -> io::Result<()> {
    let (listener, addr) = listener()?;
    {
        let accept = pin!(listener.accept());
        assert!(accept.poll(&mut Context::from_waker(Waker::noop())).is_pending());
    }
    let client = block_on(Async::<TcpStream>::connect(reactor(), addr))?;
    let (_, peer) = block_on(listener.accept())?;
    assert_eq!(peer, client.get_ref().local_addr()?);
    Ok(())
}

/// N1: a connect that waits holds no thread and can be dropped. The address is reserved for documentation: nobody answers there.
#[test]
fn a_connect_may_be_dropped_while_it_waits() {
    let start = Instant::now();
    let connect = pin!(Async::<TcpStream>::connect(reactor(), ([192, 0, 2, 1], 9).into()));
    // `Pending`, or an error at once on a machine without a network.
    let _ = connect.poll(&mut Context::from_waker(Waker::noop()));
    assert!(start.elapsed() < Duration::from_secs(1));
}

/// N4: the options of the interface.
#[test]
fn listening_with_options() -> io::Result<()> {
    let options = if cfg!(unix) { SocketOptions::new().reuse_port(true) } else { SocketOptions::new() };
    let first = bind_tcp(reactor(), ([127, 0, 0, 1], 0).into(), &options, Some(4))?;
    let addr = first.get_ref().local_addr()?;
    let client = block_on(both(Async::<TcpStream>::connect(reactor(), addr), first.accept()));
    assert!(client.0.is_ok() && client.1.is_ok());
    let second = bind_tcp(reactor(), addr, &options, Some(4));
    assert_eq!(second.is_ok(), cfg!(unix));
    let third = bind_tcp(reactor(), addr, &SocketOptions::new(), None);
    assert_eq!(third.expect_err("the port is taken").kind(), io::ErrorKind::AddrInUse);
    Ok(())
}

/// R7: the source leaves the reactor before the socket is closed, so a new socket with the same number is not mixed up with it.
#[test]
fn closed_sockets_leave_nothing_behind() -> io::Result<()> {
    for _ in 0..200 {
        let (client, server) = pair()?;
        let waiting = server.readable();
        block_on(write_all(&client, TEXT))?;
        drop(server);
        // The future outlived its socket.
        assert!(block_on(waiting).is_err());
    }
    Ok(())
}

/// N13: whoever waits gets an error when the reactor is stopped, and so does whoever comes later.
#[test]
fn stopping_ends_every_wait() -> io::Result<()> {
    let reactor = Reactor::new()?;
    let running = reactor.clone();
    let run = thread::spawn(move || running.run());
    let (first, _second) = {
        let listener = bind_tcp(&reactor, ([127, 0, 0, 1], 0).into(), &SocketOptions::new(), None)?;
        let addr = listener.get_ref().local_addr()?;
        let (client, server) = block_on(both(Async::<TcpStream>::connect(&reactor, addr), listener.accept()));
        (client?, server?)
    };
    let first = Arc::new(first);
    let waiting = spawn({
        let first = first.clone();
        async move { read(&first, &mut [0; 8]).await }
    });
    thread::sleep(Duration::from_millis(20));
    reactor.stop();
    run.join().expect("no panic");
    assert!(waiting.join().expect("no panic").is_err());
    assert!(block_on(read(&first, &mut [0; 8])).is_err());
    assert!(Async::new(&reactor, UdpSocket::bind(("127.0.0.1", 0))?).is_err());
    Ok(())
}

/// R7: whoever is woken because a socket leaves may drop a socket too, right there: a task does when its runtime has shut down.
#[test]
fn a_waker_may_drop_a_socket_while_another_one_leaves() -> io::Result<()> {
    struct Drops(Mutex<Option<Async<UdpSocket>>>);
    impl Wake for Drops {
        fn wake(self: Arc<Self>) {
            drop(self.0.lock().expect("no panic").take());
        }
    }
    // Its own: a deadlock must not reach the other tests.
    let reactor = Reactor::new()?;
    let [first, second] = [(); 2].map(|()| Async::new(&reactor, UdpSocket::bind(("127.0.0.1", 0))?));
    let first = first?;
    let waker = Waker::from(Arc::new(Drops(Mutex::new(Some(second?)))));
    assert!(first.poll_readable(&mut Context::from_waker(&waker)).is_pending());
    let (sender, receiver) = mpsc::channel();
    thread::spawn(move || {
        drop(first);
        let _ = sender.send(());
    });
    receiver.recv_timeout(PATIENCE).expect("it hangs");
    Ok(())
}

/// N14: a wait that the poller refuses leaves nothing behind that makes the next one wait for ever.
#[cfg(target_os = "linux")]
#[test]
fn every_wait_that_the_poller_refuses_is_an_error() -> io::Result<()> {
    use std::os::fd::{AsRawFd, FromRawFd, OwnedFd};
    use std::pin::Pin;
    let reactor = Reactor::new()?;
    let socket = Async::new(&reactor, UdpSocket::bind(("127.0.0.1", 0))?)?;
    // SAFETY: `socket` is forgotten below, so it does not close the descriptor again, and only asks epoll about its number.
    drop(unsafe { OwnedFd::from_raw_fd(socket.get_ref().as_raw_fd()) });
    let mut cx = Context::from_waker(Waker::noop());
    let (mut first, mut second) = (socket.writable(), socket.writable());
    for _ in 0..2 {
        assert!(matches!(socket.poll_readable(&mut cx), Poll::Ready(Err(_))));
        assert!(matches!(Pin::new(&mut first).poll(&mut cx), Poll::Ready(Err(_))));
        assert!(matches!(Pin::new(&mut second).poll(&mut cx), Poll::Ready(Err(_))));
    }
    std::mem::forget(socket);
    Ok(())
}
