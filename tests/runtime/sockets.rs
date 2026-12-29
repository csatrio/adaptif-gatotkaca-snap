//! What the sockets promise beyond those of the standard library, with which `as_std.rs` compares them.
#![allow(clippy::unwrap_used, clippy::expect_used, reason = "in a test, a missing value is the failure")]

use std::future::{Future, poll_fn};
use std::io::{self, ErrorKind};
use std::net::{SocketAddr, UdpSocket as StdUdpSocket};
use std::num::NonZeroUsize;
use std::pin::pin;
use std::task::{Context, Poll, Waker};
use std::time::{Duration, Instant};

use adaptif_gatotkaca_runtime::bytes::BytesMut;
use adaptif_gatotkaca_runtime::net::{
    GatotkacaListener, GatotkacaNet, GatotkacaStream, GatotkacaStreamRead, GatotkacaStreamWrite, ListenOptions,
};
use adaptif_gatotkaca_runtime::timers::GatotkacaTimer;
use adaptif_gatotkaca_snap::net::{ApplyOptions, SocketOptions, TcpListener, TcpStream, UdpSocket};
use adaptif_gatotkaca_snap::{RuntimeConfig, SnapHandle, SnapNet, SnapRuntime};
use adaptif_gatotkaca_snap_io::{Async, Reactor};

const HOME: &str = "127.0.0.1:0";
const LIMIT: Duration = Duration::from_millis(40);

fn options() -> SocketOptions {
    SocketOptions::new()
}

/// Runs `test` in a task of a runtime with one worker. One that hangs fails.
fn run<F: Future<Output = io::Result<()>> + Send + 'static>(test: impl FnOnce(SnapHandle) -> F) {
    let config = RuntimeConfig { worker_threads: NonZeroUsize::new(1), ..RuntimeConfig::default() };
    let runtime = SnapRuntime::new(&config).unwrap();
    let handle = runtime.handle();
    let task = handle.spawn(handle.timeout(Duration::from_secs(20), test(handle.clone())));
    runtime.block_on(task).unwrap().expect("it ends").unwrap();
}

async fn pair(handle: &SnapHandle) -> io::Result<(TcpStream, TcpStream)> {
    let listener = TcpListener::bind(handle, HOME, &options())?;
    let client = TcpStream::connect(handle, listener.local_addr()?, &options().tcp_nodelay(true)).await?;
    Ok((client, listener.accept().await?.0))
}

/// Whether a call ended for want of time, and not at once.
fn waited<T>(start: Instant, result: &io::Result<T>) -> bool {
    matches!(result, Err(error) if error.kind() == ErrorKind::WouldBlock) && start.elapsed() >= LIMIT - Duration::from_millis(5)
}

macro_rules! assert_waits {
    ($call:expr) => {{
        let start = Instant::now();
        let result = $call.await;
        assert!(waited(start, &result), "{} after {:?}: {:?}", stringify!($call), start.elapsed(), result.map(drop));
    }};
}

#[test]
fn whatever_binds_or_connects_sets_the_options_and_keeps_the_limits() {
    run(|handle| async move {
        let handle = &handle;
        let list = options().ttl_v4(9).recv_timeout(LIMIT).send_timeout(LIMIT * 3);
        let near = |time: Option<Duration>, wanted: Duration| time.unwrap().abs_diff(wanted) <= LIMIT / 3;

        let listener = TcpListener::bind(handle, HOME, &list)?;
        assert_eq!(listener.ttl()?, 9);
        assert_waits!(listener.accept());
        let address = listener.local_addr()?;
        // Kept to the end: the end of a stream needs no waiting.
        let clients = [
            TcpStream::connect(handle, address, &list).await?,
            TcpStream::connect_timeout(handle, &address, Duration::from_secs(5), &list).await?,
        ];
        for stream in &clients {
            assert_eq!(stream.ttl()?, 9);
            assert!(near(stream.read_timeout()?, LIMIT) && near(stream.write_timeout()?, LIMIT * 3));
            assert_waits!(stream.read(&mut [0]));
            assert_waits!(stream.read_buf(&mut BytesMut::with_capacity(8)));
        }
        let udp = UdpSocket::bind(handle, HOME, &list)?;
        assert_eq!(udp.ttl()?, 9);
        assert_waits!(udp.recv(&mut [0]));
        assert_waits!(udp.recv_buf_from(&mut BytesMut::with_capacity(8)));

        // Linux hands the limits of a listener on to its connections. Whatever the system does, ours does the same.
        let (server, _) = listener.accept().await?;
        if server.read_timeout()?.is_some() {
            assert_waits!(server.read(&mut [0]));
        } else {
            assert_ne!(std::env::consts::OS, "linux");
            assert!(handle.timeout(LIMIT * 2, server.read(&mut [0])).await.is_err());
        }

        // A socket of the standard library brings its own.
        let theirs = StdUdpSocket::bind(HOME)?;
        theirs.set_read_timeout(Some(LIMIT))?;
        assert_waits!(UdpSocket::from_std(handle, theirs)?.recv(&mut [0]));

        // Options can also be set later.
        options().ttl_v4(7).apply(&udp).unwrap();
        assert_eq!(udp.ttl()?, 7);
        Ok(())
    });
}

#[test]
fn an_option_that_is_refused_is_the_error_and_the_next_address_is_tried() {
    run(|handle| async move {
        let too_much = options().recv_buffer_size(u32::MAX);
        let kind = |result: io::Result<()>| result.unwrap_err().kind();
        assert_eq!(kind(UdpSocket::bind(&handle, HOME, &too_much).map(drop)), ErrorKind::InvalidInput);
        assert_eq!(kind(TcpStream::connect(&handle, HOME, &too_much).await.map(drop)), ErrorKind::InvalidInput);
        // The option is for IPv6, and refused by the first address.
        let addresses: [SocketAddr; 2] = [HOME.parse().unwrap(), "[::1]:0".parse().unwrap()];
        if StdUdpSocket::bind(addresses[1]).is_ok() {
            let listener = TcpListener::bind(&handle, &addresses[..], &options().only_v6(true))?;
            assert!(listener.local_addr()?.is_ipv6());
        }
        Ok(())
    });
}

/// One task reads while others write, each with a handle of its own, and the socket is given back only by the last one.
#[test]
fn handles_share_a_socket() {
    run(|handle| async move {
        let (client, server) = pair(&handle).await?;
        let reader = server.clone();
        let reading = handle.spawn(async move {
            let mut all = Vec::new();
            reader.read_to_end(&mut all).await.map(|count| (count, all))
        });
        let echo = server.clone();
        let writing = handle.spawn(async move { echo.write_all(&[7; 1 << 20]).await });
        let mut got = vec![0; 1 << 20];
        client.read_exact(&mut got).await?;
        client.write_all(b"done").await?;
        client.shutdown(std::net::Shutdown::Write)?;
        assert!(got.iter().all(|&byte| byte == 7));
        writing.await.unwrap()?;
        assert_eq!(reading.await.unwrap()?, (4, b"done".to_vec()));

        let another = client.clone();
        let client = client.into_std().expect_err("there is another handle");
        drop(another);
        // It still works, as it is the same one.
        client.set_ttl(5)?;
        assert_eq!(client.into_std().unwrap().ttl()?, 5);
        Ok(())
    });
}

#[test]
fn a_receive_that_is_dropped_loses_nothing() {
    run(|handle| async move {
        let (client, server) = pair(&handle).await?;
        for round in 0..50u8 {
            let mut buf = [0; 4];
            {
                let mut read = pin!(server.read(&mut buf));
                assert!(poll_fn(|cx| Poll::Ready(read.as_mut().poll(cx))).await.is_pending());
                client.write_all(&[round]).await?;
            }
            assert_eq!((server.read(&mut buf).await?, buf[0]), (1, round));
        }
        Ok(())
    });
}

/// The runtime interface does not know them, and whoever implements a protocol on it would take a `WouldBlock` for a failure.
#[test]
fn whoever_uses_the_interface_sees_no_limit_and_no_mode() {
    run(|handle| async move {
        let (client, mut server) = pair(&handle).await?;
        server.set_read_timeout(Some(LIMIT))?;
        server.set_nonblocking(true)?;
        let timer = handle.clone();
        let late = handle.spawn(async move {
            timer.sleep(LIMIT * 3).await;
            client.write_all(b"late").await?;
            Ok::<_, io::Error>(client)
        });
        let (count, buf) = GatotkacaStreamRead::read(&mut server, Vec::with_capacity(8)).await;
        assert_eq!((count?, &buf[..]), (4, &b"late"[..]));
        let client = late.await.unwrap()?;
        assert_eq!(server.read(&mut [0]).await.unwrap_err().kind(), ErrorKind::WouldBlock);

        let (mut half, _other) = server.into_split();
        client.write_all(b"half").await?;
        assert_eq!(half.read_buf(&mut BytesMut::with_capacity(8)).await?, 4);
        Ok(())
    });
}

/// What the interface hands out has its calls by their names, and becomes a socket with those of the standard library, and back.
#[test]
fn a_socket_changes_its_shape() {
    run(|handle| async move {
        let net = SnapNet::new(&handle);
        let listener = net.bind_tcp(HOME.parse().unwrap(), ListenOptions::new()).await?;
        let client = net.connect_tcp(listener.local_addr()?).await?;
        let (mut server, _) = TcpListener::from(listener).accept().await?;
        let raw = client.get_ref().local_addr()?;
        let client = TcpStream::from(client);
        assert_eq!(client.local_addr()?, raw);
        client.write_all(b"shape").await?;
        let (count, buf) = GatotkacaStreamRead::read(&mut server, Vec::with_capacity(8)).await;
        assert_eq!((count?, &buf[..]), (5, &b"shape"[..]));
        let mut client: <SnapNet as GatotkacaNet>::TcpStream = client.into();
        client.write_all(b"back".to_vec()).await.0?;
        assert_eq!(server.read(&mut [0; 8]).await?, 4);
        Ok(())
    });
}

/// For any call of the standard library that has no `async` one here.
#[test]
fn a_socket_tells_when_it_is_ready() {
    run(|handle| async move {
        let (one, other) = (UdpSocket::bind(&handle, HOME, &options())?, UdpSocket::bind(&handle, HOME, &options())?);
        one.writable().await?;
        let mut buf = [0; 4];
        assert_eq!(other.get_ref().recv(&mut buf).unwrap_err().kind(), ErrorKind::WouldBlock, "it does not block");
        assert!(poll_fn(|cx| Poll::Ready(other.poll_readable(cx))).await.is_pending());
        one.send_to(b"now", other.local_addr()?).await?;
        poll_fn(|cx| other.poll_readable(cx)).await?;
        assert_eq!(other.get_ref().recv(&mut buf)?, 3);
        Ok(())
    });
}

/// Always ready to read and to write: neither ever has to wait.
#[test]
fn a_busy_socket_shares_its_thread() {
    run(|handle| async move {
        let socket = UdpSocket::bind(&handle, HOME, &options())?;
        socket.connect(socket.local_addr()?)?;
        let _busy = handle.spawn(async move {
            loop {
                socket.send(b"round").await.unwrap();
                socket.recv(&mut [0; 8]).await.unwrap();
            }
        });
        for _ in 0..20 {
            handle.sleep(Duration::from_millis(1)).await;
        }
        Ok(())
    });
}

/// A limit does not outlive the runtime that keeps its time.
#[test]
fn a_call_with_a_limit_ends_with_the_runtime() {
    let runtime = SnapRuntime::new(&RuntimeConfig::default()).unwrap();
    let handle = runtime.handle();
    let socket = UdpSocket::bind(&handle, HOME, &options()).unwrap();
    socket.set_read_timeout(Some(Duration::from_secs(60))).unwrap();
    let waiting = socket.clone();
    let mut buf = [0; 4];
    let mut receive = pin!(waiting.recv(&mut buf));
    assert!(receive.as_mut().poll(&mut Context::from_waker(Waker::noop())).is_pending());
    runtime.shutdown(None);
    for result in [runtime.block_on(receive), runtime.block_on(socket.recv(&mut [0]))] {
        assert_ne!(result.unwrap_err().kind(), ErrorKind::WouldBlock);
    }
}

#[test]
fn a_reactor_without_timers_refuses_limits() {
    let socket = Async::new(&Reactor::new().unwrap(), StdUdpSocket::bind(HOME).unwrap()).unwrap();
    let socket = UdpSocket::from(socket);
    assert_eq!(socket.set_read_timeout(Some(LIMIT)).unwrap_err().kind(), ErrorKind::Unsupported);
    socket.set_read_timeout(None).unwrap();
}

#[cfg(target_os = "linux")]
mod linux {
    use std::os::linux::net::SocketAddrExt;
    use std::os::unix::net::{SocketAddr as UnixSocketAddr, UnixDatagram as StdUnixDatagram};

    use adaptif_gatotkaca_runtime::net::GatotkacaDatagramSocket;
    use adaptif_gatotkaca_snap::net::{UnixDatagram, UnixListener, UnixStream};
    use adaptif_gatotkaca_snap_io::{listen_tcp, listen_unix};

    use super::*;

    fn name(what: &str) -> UnixSocketAddr {
        UnixSocketAddr::from_abstract_name(format!("snap-sockets-{}-{what}", std::process::id())).unwrap()
    }

    #[test]
    fn unix_sockets_keep_the_limits_of_their_options() {
        run(|handle| async move {
            let list = options().recv_timeout(LIMIT);
            let listener = UnixListener::bind_addr(&handle, &name("limits"), &list)?;
            assert_waits!(listener.accept());
            let client = UnixStream::connect_addr(&handle, &name("limits"), &list).await?;
            assert_waits!(client.read(&mut [0]));
            assert_waits!(UnixDatagram::bind_addr(&handle, &name("messages"), &list)?.recv(&mut [0]));
            // Unlike with TCP, a connection has no limit of its listener's.
            let (server, _) = listener.accept().await?;
            assert_eq!(server.read_timeout()?, None);
            assert!(handle.timeout(LIMIT * 2, server.read(&mut [0])).await.is_err());
            Ok(())
        });
    }

    /// Both listeners have as many connections as may wait there, and take none.
    #[test]
    fn a_connect_waits_no_longer_than_a_send_may() {
        run(|handle| async move {
            let limited = options().send_timeout(LIMIT);
            let (tcp, _unix) = (listen_tcp(HOME.parse().unwrap(), &options(), Some(0))?, listen_unix(&name("full"), &options(), Some(0))?);
            let address = tcp.local_addr()?;
            let _first = (std::net::TcpStream::connect(address)?, std::os::unix::net::UnixStream::connect_addr(&name("full"))?);
            assert_waits!(TcpStream::connect(&handle, address, &limited));
            assert_waits!(UnixStream::connect_addr(&handle, &name("full"), &limited));
            // Its own limit counts.
            let result = TcpStream::connect_timeout(&handle, &address, LIMIT, &options().send_timeout(Duration::from_millis(1))).await;
            assert_eq!(result.unwrap_err().kind(), ErrorKind::TimedOut);
            Ok(())
        });
    }

    /// Its pauses need timers, and this reactor has none.
    #[test]
    fn a_message_for_a_full_peer_arrives_without_timers_too() {
        let to = name("no-timers");
        let receiver = StdUnixDatagram::bind_addr(&to).unwrap();
        receiver.set_read_timeout(Some(Duration::from_secs(5))).unwrap();
        let mut full = Vec::new();
        loop {
            let sender = StdUnixDatagram::unbound().unwrap();
            sender.set_nonblocking(true).unwrap();
            let sent = std::iter::from_fn(|| sender.send_to_addr(b"x", &to).ok()).count();
            full.push(sender);
            if sent == 0 {
                break;
            }
        }
        let reactor = Reactor::new().unwrap();
        let polls = std::thread::spawn({
            let reactor = reactor.clone();
            move || reactor.run()
        });
        let sender = UnixDatagram::from(Async::new(&reactor, StdUnixDatagram::unbound().unwrap()).unwrap());
        let runtime = SnapRuntime::new(&RuntimeConfig::default()).unwrap();
        let handle = runtime.handle();
        let sent = runtime.block_on(async {
            let mut send = pin!(sender.send_to_addr(b"y", &to));
            assert!(handle.timeout(LIMIT, send.as_mut()).await.is_err(), "there is no room");
            receiver.recv(&mut [0; 4]).unwrap();
            // Polled only when it is woken: a task of its own would be, too.
            let send = std::sync::Mutex::new(send);
            let woken = std::sync::Arc::new(Flag::default());
            let waker = Waker::from(woken.clone());
            let start = Instant::now();
            loop {
                if let Poll::Ready(sent) = send.lock().unwrap().as_mut().poll(&mut Context::from_waker(&waker)) {
                    return Some(sent);
                }
                while !woken.0.swap(false, std::sync::atomic::Ordering::SeqCst) {
                    if start.elapsed() > Duration::from_secs(5) {
                        return None;
                    }
                    handle.sleep(Duration::from_millis(1)).await;
                }
            }
        });
        reactor.stop();
        polls.join().unwrap();
        assert_eq!(sent.expect("nobody wakes it, although there is room").unwrap(), 1);
    }

    #[derive(Default)]
    struct Flag(std::sync::atomic::AtomicBool);
    impl std::task::Wake for Flag {
        fn wake(self: std::sync::Arc<Self>) {
            self.0.store(true, std::sync::atomic::Ordering::SeqCst);
        }
    }

    /// The system says that the sender is writable, as it has room itself: whoever believes that tries again at once, thousands of times
    /// (`PARITY.md`, N15).
    #[test]
    fn a_message_for_a_full_peer_waits_without_trying_all_the_time() {
        run(|handle| async move {
            let receiver = StdUnixDatagram::bind_addr(&name("spin"))?;
            // A sender is also full with what it sent itself: so more of them, until a new one finds no room.
            let mut full = Vec::new();
            loop {
                let sender = StdUnixDatagram::unbound()?;
                sender.set_nonblocking(true)?;
                let sent = std::iter::from_fn(|| sender.send_to_addr(b"x", &name("spin")).ok()).count();
                full.push(sender);
                if sent == 0 {
                    break;
                }
            }
            let sender = UnixDatagram::unbound(&handle)?;
            let to = name("spin");
            for interface in [false, true] {
                let mut send = pin!(async {
                    if interface {
                        GatotkacaDatagramSocket::send_to(&sender, b"y".to_vec(), &to).await.0
                    } else {
                        sender.send_to_addr(b"y", &to).await
                    }
                });
                let mut polls = 0;
                let counted = poll_fn(|cx| {
                    polls += 1;
                    send.as_mut().poll(cx)
                });
                let mut counted = pin!(counted);
                assert!(handle.timeout(Duration::from_millis(150), counted.as_mut()).await.is_err());
                receiver.recv(&mut [0; 4])?;
                assert_eq!(counted.await?, 1, "it goes on once there is room");
                assert!(polls < 200, "{polls} polls");
            }
            Ok(())
        });
    }
}
