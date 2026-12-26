//! Each case runs on async-net and on snap's `io`, and must end the same way: `PARITY.md`, rows N1 to N10.
#![cfg(unix)]

use std::fmt::Debug;
use std::future::{Future, poll_fn};
use std::io::{self, Read, Write};
use std::net::{SocketAddr, TcpListener, TcpStream};
use std::os::fd::AsFd;
use std::os::unix::net::{SocketAddr as UnixSocketAddr, UnixListener, UnixStream};
use std::path::PathBuf;
use std::pin::Pin;
use std::sync::{Arc, OnceLock};
use std::thread;
use std::time::Duration;

use adaptif_gatotkaca_snap_io::{Async, ListenConfig, Reactors, Ready, Socket, bind_tcp};
use futures_lite::future::{block_on, zip};
use futures_lite::io::{AsyncReadExt, AsyncWriteExt};

/// Two reactors with a thread in each that sleeps there, as the workers of a runtime do.
fn reactor() -> &'static Arc<Reactors> {
    static REACTORS: OnceLock<Arc<Reactors>> = OnceLock::new();
    REACTORS.get_or_init(|| {
        let reactors = Reactors::new(2).unwrap();
        for index in 0..2 {
            let reactors = reactors.clone();
            thread::spawn(move || {
                reactors.enter(index);
                loop {
                    reactors.sleep(index, None);
                }
            });
        }
        reactors
    })
}

/// What two results have to agree on.
fn kind<T: Debug>(result: io::Result<T>) -> Result<(), io::ErrorKind> {
    result.map(drop).map_err(|error| error.kind())
}

/// A stream as snap's `net` builds it.
struct Snap<T: Socket>(Arc<Async<T>>, Option<Ready>, Option<Ready>);

impl<T: Socket> Snap<T>
where
    for<'a> &'a T: Read + Write,
{
    fn new(stream: Async<T>) -> Self {
        Self(Arc::new(stream), None, None)
    }
    async fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        poll_fn(|cx| self.0.poll_read_with(&mut self.1, cx, |mut stream| stream.read(buf))).await
    }
    async fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        poll_fn(|cx| self.0.poll_write_with(&mut self.2, cx, |mut stream| stream.write(buf))).await
    }
}

fn snap_pair() -> (Snap<TcpStream>, Snap<TcpStream>, SocketAddr) {
    let listener = bind_tcp(reactor(), ([127, 0, 0, 1], 0).into(), ListenConfig::default()).unwrap();
    let addr = listener.get_ref().local_addr().unwrap();
    let (client, server) = block_on(zip(Async::<TcpStream>::connect(reactor(), addr), listener.accept()));
    (Snap::new(client.unwrap()), Snap::new(server.unwrap().0), addr)
}

fn smol_pair() -> (async_net::TcpStream, async_net::TcpStream, SocketAddr) {
    block_on(async {
        let listener = async_net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let (client, server) = zip(async_net::TcpStream::connect(addr), listener.accept()).await;
        (client.unwrap(), server.unwrap().0, addr)
    })
}

fn temp(name: &str) -> PathBuf {
    let path = std::env::temp_dir().join(format!("snap-parity-{name}-{}", std::process::id()));
    let _ = std::fs::remove_file(&path);
    path
}

/// N1: a refused connect.
#[test]
fn connecting_to_a_closed_port() {
    let free = TcpListener::bind("127.0.0.1:0").unwrap().local_addr().unwrap();
    let smol = kind(block_on(async_net::TcpStream::connect(free)));
    let snap = kind(block_on(Async::<TcpStream>::connect(reactor(), free)));
    assert_eq!(smol, Err(io::ErrorKind::ConnectionRefused));
    assert_eq!(snap, smol);
}

/// N1: addresses the system refuses at once.
#[test]
fn connecting_to_impossible_addresses() {
    for addr in ["0.0.0.0:0", "255.255.255.255:1", "[::1]:1", "[ff02::1]:1"] {
        let addr: SocketAddr = addr.parse().unwrap();
        let smol = kind(block_on(async_net::TcpStream::connect(addr)));
        let snap = kind(block_on(Async::<TcpStream>::connect(reactor(), addr)));
        assert_eq!(snap, smol, "{addr}");
        assert!(smol.is_err());
    }
}

/// N4: std's bind.
#[test]
fn binding_twice() {
    let taken = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = taken.local_addr().unwrap();
    let smol = kind(block_on(async_net::TcpListener::bind(addr)));
    let snap = kind(bind_tcp(reactor(), addr, ListenConfig::default()));
    assert_eq!(smol, Err(io::ErrorKind::AddrInUse));
    assert_eq!(snap, smol);
}

/// N10: what the kernel says of the sockets that connect and accept give.
#[test]
fn the_flags_of_the_sockets() {
    fn flags(socket: impl AsFd) -> String {
        let fd = socket.as_fd();
        let mut all = format!("{:?} {:?}", rustix::fs::fcntl_getfl(fd).unwrap(), rustix::io::fcntl_getfd(fd).unwrap());
        #[cfg(target_vendor = "apple")]
        all.push_str(&format!(" nosigpipe={}", rustix::net::sockopt::socket_nosigpipe(fd).unwrap()));
        all.push_str(&format!(" nodelay={}", rustix::net::sockopt::tcp_nodelay(fd).unwrap_or(false)));
        all
    }
    let (smol_client, smol_server, _) = smol_pair();
    let (snap_client, snap_server, _) = snap_pair();
    assert_eq!(flags(snap_client.0.get_ref()), flags(&smol_client));
    assert_eq!(flags(snap_server.0.get_ref()), flags(&smol_server));
    assert!(flags(&smol_client).contains("NONBLOCK") && flags(&smol_client).contains("CLOEXEC"));
}

/// N7: closing the write side, once and twice, and writing after it.
#[test]
fn closing_and_writing_after_it() {
    // The sockets alone: snap's streams, one layer up, do not return the error of a second close.
    let (mut client, mut server, _) = smol_pair();
    let smol = block_on(async {
        let first = kind(client.close().await);
        let end = server.read(&mut [0; 8]).await.unwrap();
        (first, end, kind(client.write(b"x").await), kind(client.close().await), kind(client.flush().await))
    });
    let (mut client, mut server, _) = snap_pair();
    let close = |stream: &Snap<TcpStream>| kind(stream.0.get_ref().shutdown(std::net::Shutdown::Write));
    let first = close(&client);
    let end = block_on(server.read(&mut [0; 8])).unwrap();
    let snap = (first, end, kind(block_on(client.write(b"x"))), close(&client), kind(client.0.get_ref().flush()));
    assert_eq!(snap, smol);
}

/// N6: writing to a peer that is gone, until it shows.
#[test]
fn writing_to_a_peer_that_is_gone() {
    let (mut client, server, _) = smol_pair();
    drop(server);
    let smol = block_on(async {
        loop {
            if let Err(error) = client.write(&[0; 1024]).await {
                return error.kind();
            }
            thread::sleep(Duration::from_millis(1));
        }
    });
    let (mut client, server, _) = snap_pair();
    drop(server);
    let snap = block_on(async {
        loop {
            if let Err(error) = client.write(&[0; 1024]).await {
                return error.kind();
            }
            thread::sleep(Duration::from_millis(1));
        }
    });
    assert_eq!(snap, smol);
}

/// N6: clones of a stream wait on their own, and all are woken.
#[test]
fn clones_wait_on_their_own() {
    let (client, mut server, _) = smol_pair();
    let readers: Vec<_> = (0..3)
        .map(|_| {
            let mut clone = client.clone();
            thread::spawn(move || block_on(async { clone.read(&mut [0; 1]).await.unwrap() }))
        })
        .collect();
    thread::sleep(Duration::from_millis(20));
    block_on(server.write_all(b"abc")).unwrap();
    let smol: usize = readers.into_iter().map(|reader| reader.join().unwrap()).sum();

    let (client, mut server, _) = snap_pair();
    let readers: Vec<_> = (0..3)
        .map(|_| {
            let mut clone = Snap(client.0.clone(), None, None);
            thread::spawn(move || block_on(clone.read(&mut [0; 1])).unwrap())
        })
        .collect();
    thread::sleep(Duration::from_millis(20));
    assert_eq!(block_on(server.write(b"abc")).unwrap(), 3);
    let snap: usize = readers.into_iter().map(|reader| reader.join().unwrap()).sum();
    assert_eq!((snap, smol), (3, 3));
}

/// N9: Unix connects that fail: no file, nobody listening, not a socket, a queue that is full.
#[test]
fn unix_connects_that_fail() {
    let connect = |path: &PathBuf| {
        let smol = kind(block_on(async_net::unix::UnixStream::connect(path)));
        let addr = UnixSocketAddr::from_pathname(path).unwrap();
        (kind(block_on(Async::<UnixStream>::connect(reactor(), &addr))), smol)
    };
    let missing = temp("missing");
    let (snap, smol) = connect(&missing);
    assert_eq!((snap, smol), (Err(io::ErrorKind::NotFound), Err(io::ErrorKind::NotFound)));

    let left = temp("left");
    drop(UnixListener::bind(&left).unwrap());
    let (snap, smol) = connect(&left);
    assert_eq!((snap, smol), (Err(io::ErrorKind::ConnectionRefused), Err(io::ErrorKind::ConnectionRefused)));

    let file = temp("file");
    std::fs::write(&file, "").unwrap();
    let (snap, smol) = connect(&file);
    assert_eq!(snap, smol);
    assert!(smol.is_err());

    let full = temp("full");
    let socket = rustix::net::socket(rustix::net::AddressFamily::UNIX, rustix::net::SocketType::STREAM, None).unwrap();
    rustix::net::bind(&socket, &rustix::net::SocketAddrUnix::new(&full).unwrap()).unwrap();
    rustix::net::listen(&socket, 1).unwrap();
    let mut waiting = Vec::new();
    // Nobody accepts: sooner or later there is no room.
    let addr = UnixSocketAddr::from_pathname(&full).unwrap();
    let mut first_failure = None;
    for _ in 0..16 {
        match block_on(connect_or_timeout(Box::pin(async_net::unix::UnixStream::connect(full.clone())))) {
            Some(Ok(stream)) => waiting.push(stream),
            failed => {
                first_failure = Some(failed.map_or(Ok(()), kind));
                break;
            }
        }
    }
    let smol = first_failure.expect("the queue fills up");
    let snap = block_on(connect_or_timeout(Box::pin(Async::<UnixStream>::connect(reactor(), &addr))));
    assert_eq!(snap.map_or(Ok(()), kind), smol);
    for path in [left, file, full] {
        let _ = std::fs::remove_file(path);
    }
}

/// `None` if it still waits after a while.
async fn connect_or_timeout<T>(connect: Pin<Box<impl Future<Output = T>>>) -> Option<T> {
    futures_lite::future::or(async { Some(connect.await) }, async {
        async_io::Timer::after(Duration::from_millis(200)).await;
        None
    })
    .await
}
