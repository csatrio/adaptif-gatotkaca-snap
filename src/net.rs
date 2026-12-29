//! TCP, UDP and Unix-domain sockets. What they do is `io`'s, which follows smol; here they get the shape of the runtime interface.

use std::fmt;
use std::future::{Future, poll_fn};
use std::io::{self, IoSlice, Write};
use std::net::{IpAddr, Shutdown, SocketAddr, ToSocketAddrs};
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll, ready};

use adaptif_gatotkaca_runtime::bytes::{BufMut, Bytes};
use adaptif_gatotkaca_runtime::net::{
    GatotkacaAsyncRead, GatotkacaAsyncWrite, GatotkacaDatagramSocket, GatotkacaListener, GatotkacaNet, GatotkacaStream,
    GatotkacaStreamRead, GatotkacaStreamWrite, GatotkacaTcpStream, ListenOptions, TlsAcceptError,
};
#[cfg(unix)]
use adaptif_gatotkaca_runtime::net::{GatotkacaUnixStream, UnixCredentials, UnixSocketAddr};
use adaptif_gatotkaca_snap_contracts::socket::SocketOptions;
#[cfg(unix)]
use adaptif_gatotkaca_snap_io::recv_buf_from_unix;
use adaptif_gatotkaca_snap_io::{Async, Ready, Socket, bind_tcp, recv_buf};
// What the interface wants of a datagram that is longer than the buffer, which is that it is cut, needs calls of our own on Windows.
#[cfg(not(windows))]
use adaptif_gatotkaca_snap_io::{recv_buf as recv_cut, recv_buf_from as recv_from_cut};
#[cfg(windows)]
use adaptif_gatotkaca_snap_io::{recv_cut, recv_from_cut};

use crate::budget;
use crate::fs::{File, with_spare};
use crate::handle::SnapHandle;

/// Networking of a runtime: its sockets wait in the runtime's reactor, which whoever waits polls.
#[derive(Debug, Clone)]
pub struct SnapNet(SnapHandle);

impl SnapNet {
    /// Networking for the runtime of `handle`.
    pub fn new(handle: &SnapHandle) -> Self {
        Self(handle.clone())
    }

    fn register<T: Socket>(&self, socket: T) -> io::Result<Async<T>> {
        Async::new(&self.0.executor.reactor, socket)
    }

    /// Runs a call that blocks on the blocking pool.
    async fn blocking<T: Send + 'static>(&self, work: impl FnOnce() -> io::Result<T> + Send + 'static) -> io::Result<T> {
        self.0.spawn_blocking(work).await.map_err(io::Error::other)?
    }

    #[cfg(any(unix, windows))]
    async fn connect(&self, addr: SocketAddr) -> io::Result<Async<std::net::TcpStream>> {
        Async::<std::net::TcpStream>::connect(&self.0.executor.reactor, addr).await
    }

    /// Where there is no way to connect without blocking.
    #[cfg(not(any(unix, windows)))]
    async fn connect(&self, addr: SocketAddr) -> io::Result<Async<std::net::TcpStream>> {
        self.register(self.blocking(move || std::net::TcpStream::connect(addr)).await?)
    }
}

/// No TLS here: there is no value of this type, so nobody can ask for a handshake. An application puts a TLS library over a [`TcpStream`].
#[derive(Debug, Clone, Copy)]
pub enum NoTls {}

impl GatotkacaNet for SnapNet {
    type File = File;
    type TcpListener = TcpListener;
    type TcpStream = TcpStream;
    type UdpSocket = UdpSocket;
    #[cfg(unix)]
    type UnixListener = UnixListener;
    #[cfg(unix)]
    type UnixStream = UnixStream;
    #[cfg(unix)]
    type UnixDatagram = UnixDatagram;
    type TlsAcceptor = NoTls;
    type TlsStream = TcpStream;

    async fn bind_tcp(&self, addr: SocketAddr, options: ListenOptions) -> io::Result<TcpListener> {
        let set = if options.reuse_port { SocketOptions::new().reuse_port(true) } else { SocketOptions::new() };
        bind_tcp(&self.0.executor.reactor, addr, &set, options.backlog).map(Listener)
    }

    async fn connect_tcp(&self, addr: SocketAddr) -> io::Result<TcpStream> {
        self.connect(addr).await.map(Stream::new)
    }

    async fn bind_udp(&self, addr: SocketAddr) -> io::Result<UdpSocket> {
        self.register(std::net::UdpSocket::bind(addr)?).map(Datagram)
    }

    fn resolve(&self, host: &str, port: u16) -> impl Future<Output = io::Result<Vec<SocketAddr>>> + Send {
        let literal = host.parse::<IpAddr>().map(|ip| SocketAddr::new(ip, port));
        let host = host.to_owned();
        async move {
            match literal {
                Ok(addr) => Ok(vec![addr]),
                Err(_) => self.blocking(move || Ok((host.as_str(), port).to_socket_addrs()?.collect())).await,
            }
        }
    }

    #[cfg(unix)]
    async fn bind_unix(&self, addr: &UnixSocketAddr) -> io::Result<UnixListener> {
        check_named(addr)?;
        self.register(std::os::unix::net::UnixListener::bind_addr(addr)?).map(Listener)
    }

    #[cfg(unix)]
    async fn connect_unix(&self, addr: &UnixSocketAddr) -> io::Result<UnixStream> {
        Async::<std::os::unix::net::UnixStream>::connect(&self.0.executor.reactor, addr).await.map(Stream::new)
    }

    #[cfg(unix)]
    fn unix_stream_pair(&self) -> io::Result<(UnixStream, UnixStream)> {
        let (left, right) = std::os::unix::net::UnixStream::pair()?;
        Ok((Stream::new(self.register(left)?), Stream::new(self.register(right)?)))
    }

    #[cfg(unix)]
    async fn bind_unix_datagram(&self, addr: &UnixSocketAddr) -> io::Result<UnixDatagram> {
        check_named(addr)?;
        self.register(std::os::unix::net::UnixDatagram::bind_addr(addr)?).map(Datagram)
    }

    #[cfg(unix)]
    fn unbound_unix_datagram(&self) -> io::Result<UnixDatagram> {
        self.register(std::os::unix::net::UnixDatagram::unbound()?).map(Datagram)
    }

    #[cfg(unix)]
    fn unix_datagram_pair(&self) -> io::Result<(UnixDatagram, UnixDatagram)> {
        let (left, right) = std::os::unix::net::UnixDatagram::pair()?;
        Ok((Datagram(self.register(left)?), Datagram(self.register(right)?)))
    }

    async fn accept_tls(&self, acceptor: &NoTls, _: TcpStream) -> Result<TcpStream, TlsAcceptError<TcpStream>> {
        match *acceptor {}
    }
}

/// Linux would pick a name of its own for an unnamed address; the interface wants an error.
#[cfg(unix)]
fn check_named(addr: &UnixSocketAddr) -> io::Result<()> {
    if addr.is_unnamed() { Err(io::Error::new(io::ErrorKind::InvalidInput, "cannot bind to an unnamed address")) } else { Ok(()) }
}

/// Takes one operation from the budget before a call that may never have to wait.
async fn proceed() {
    poll_fn(budget::poll_proceed).await;
}

// ===== listeners =====

/// A listening socket.
#[derive(Debug)]
pub struct Listener<T: Socket>(Async<T>);

/// A TCP listener.
pub type TcpListener = Listener<std::net::TcpListener>;
/// A Unix-domain listener.
#[cfg(unix)]
pub type UnixListener = Listener<std::os::unix::net::UnixListener>;

impl<T: Socket> From<Async<T>> for Listener<T> {
    fn from(socket: Async<T>) -> Self {
        Self(socket)
    }
}

impl GatotkacaListener for TcpListener {
    type Stream = TcpStream;
    type Addr = SocketAddr;

    async fn accept(&self) -> io::Result<(TcpStream, SocketAddr)> {
        proceed().await;
        let (stream, addr) = self.0.accept().await?;
        Ok((Stream::new(stream), addr))
    }

    fn local_addr(&self) -> io::Result<SocketAddr> {
        self.0.get_ref().local_addr()
    }
}

#[cfg(unix)]
impl GatotkacaListener for UnixListener {
    type Stream = UnixStream;
    type Addr = UnixSocketAddr;

    async fn accept(&self) -> io::Result<(UnixStream, UnixSocketAddr)> {
        proceed().await;
        let (stream, addr) = self.0.accept().await?;
        Ok((Stream::new(stream), addr))
    }

    fn local_addr(&self) -> io::Result<UnixSocketAddr> {
        self.0.get_ref().local_addr()
    }
}

// ===== streams =====

mod sealed {
    use super::{Shutdown, Socket, Write, io};

    /// A socket that is a stream of bytes.
    pub trait StreamSocket: Socket {
        fn writer(&self) -> impl Write;
        fn close(&self) -> io::Result<()>;
    }

    impl StreamSocket for std::net::TcpStream {
        fn writer(&self) -> impl Write {
            self
        }
        fn close(&self) -> io::Result<()> {
            self.shutdown(Shutdown::Write)
        }
    }

    #[cfg(unix)]
    impl StreamSocket for std::os::unix::net::UnixStream {
        fn writer(&self) -> impl Write {
            self
        }
        fn close(&self) -> io::Result<()> {
            self.shutdown(Shutdown::Write)
        }
    }
}
use sealed::StreamSocket;

/// Shuts the write side of a stream down. If the connection is gone or shut down already, macOS and the BSDs call it "not connected". That
/// is no error here, as in tokio: whoever shuts down wants just that (`PARITY.md`, N7).
fn shut_down(result: io::Result<()>) -> io::Result<()> {
    match result {
        Err(error) if error.kind() == io::ErrorKind::NotConnected => Ok(()),
        result => result,
    }
}

/// The half of a stream that reads.
pub struct ReadHalf<T: Socket> {
    socket: Arc<Async<T>>,
    /// What a poll waits for. Of this value alone: another half or stream on the same socket waits on its own.
    waiting: Option<Ready>,
}

/// The half of a stream that writes.
pub struct WriteHalf<T: Socket> {
    socket: Arc<Async<T>>,
    waiting: Option<Ready>,
}

/// A connected stream.
pub struct Stream<T: Socket> {
    read: ReadHalf<T>,
    write: WriteHalf<T>,
}

/// A TCP connection.
pub type TcpStream = Stream<std::net::TcpStream>;
/// A Unix-domain connection.
#[cfg(unix)]
pub type UnixStream = Stream<std::os::unix::net::UnixStream>;

impl<T: Socket> Stream<T> {
    /// A stream on a connected socket.
    pub fn new(socket: Async<T>) -> Self {
        let socket = Arc::new(socket);
        Self { read: ReadHalf { socket: socket.clone(), waiting: None }, write: WriteHalf { socket, waiting: None } }
    }

    /// The socket itself, for calls that do not wait.
    pub fn get_ref(&self) -> &T {
        self.read.socket.get_ref()
    }

    /// The socket itself, out of the reactor. It stays non-blocking.
    ///
    /// # Errors
    ///
    /// If somebody still holds a clone of [`socket`](Self::socket).
    pub fn into_socket(self) -> io::Result<T> {
        let Self { read, write } = self;
        drop(write);
        Arc::into_inner(read.socket).map(Async::into_inner).ok_or_else(|| io::Error::other("the socket is in use elsewhere"))
    }

    /// The socket with its place in the reactor.
    pub fn socket(&self) -> &Arc<Async<T>> {
        &self.read.socket
    }
}

/// Takes one operation from the budget, and gives it back if the operation has to wait.
fn budgeted<R>(cx: &mut Context<'_>, op: impl FnOnce(&mut Context<'_>) -> Poll<R>) -> Poll<R> {
    ready!(budget::poll_proceed(cx));
    let polled = op(cx);
    if polled.is_pending() {
        budget::give_back();
    }
    polled
}

impl<T: StreamSocket> ReadHalf<T> {
    /// Reads into the free room of `buf`, behind what it holds, and returns how many bytes came; 0 is the end of the stream.
    ///
    /// The system writes right into that room, which need not be initialized: into a `BytesMut` nothing is zeroed and nothing copied. It says how
    /// much is read at most, so `reserve` first: a `BytesMut` or a `Vec` without room makes a little, and into a slice without room comes nothing,
    /// which looks like the end. To keep what came, take it out with `split`; `reserve` uses the memory again once nobody has a part of it.
    ///
    /// Dropping the future loses nothing: what came is in `buf`.
    ///
    /// # Errors
    ///
    /// The system's error. `buf` is as it was then.
    pub async fn read_buf(&mut self, buf: &mut impl BufMut) -> io::Result<usize> {
        poll_fn(|cx| self.poll_read_buf(cx, buf)).await
    }

    /// As [`read_buf`](Self::read_buf), for code that polls.
    ///
    /// # Errors
    ///
    /// As [`read_buf`](Self::read_buf).
    pub fn poll_read_buf(&mut self, cx: &mut Context<'_>, buf: &mut impl BufMut) -> Poll<io::Result<usize>> {
        budgeted(cx, |cx| self.socket.poll_read_with(&mut self.waiting, cx, |socket| recv_buf(socket, buf)))
    }
}

impl<T: StreamSocket> Stream<T> {
    /// As [`ReadHalf::read_buf`].
    ///
    /// # Errors
    ///
    /// As [`ReadHalf::read_buf`].
    pub async fn read_buf(&mut self, buf: &mut impl BufMut) -> io::Result<usize> {
        self.read.read_buf(buf).await
    }

    /// As [`ReadHalf::read_buf`], for code that polls.
    ///
    /// # Errors
    ///
    /// As [`ReadHalf::read_buf`].
    pub fn poll_read_buf(&mut self, cx: &mut Context<'_>, buf: &mut impl BufMut) -> Poll<io::Result<usize>> {
        self.read.poll_read_buf(cx, buf)
    }
}

impl<T: StreamSocket> GatotkacaAsyncRead for ReadHalf<T> {
    fn poll_read(mut self: Pin<&mut Self>, cx: &mut Context<'_>, mut buf: &mut [u8]) -> Poll<io::Result<usize>> {
        self.poll_read_buf(cx, &mut buf)
    }
}

impl<T: StreamSocket> GatotkacaAsyncWrite for WriteHalf<T> {
    fn poll_write(mut self: Pin<&mut Self>, cx: &mut Context<'_>, buf: &[u8]) -> Poll<io::Result<usize>> {
        let this = &mut *self;
        budgeted(cx, |cx| this.socket.poll_write_with(&mut this.waiting, cx, |socket| socket.writer().write(buf)))
    }

    fn poll_write_vectored(mut self: Pin<&mut Self>, cx: &mut Context<'_>, bufs: &[IoSlice<'_>]) -> Poll<io::Result<usize>> {
        let this = &mut *self;
        budgeted(cx, |cx| this.socket.poll_write_with(&mut this.waiting, cx, |socket| socket.writer().write_vectored(bufs)))
    }

    fn is_write_vectored(&self) -> bool {
        true
    }

    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        let this = &mut *self;
        this.socket.poll_write_with(&mut this.waiting, cx, |socket| socket.writer().flush())
    }

    fn poll_shutdown(self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<io::Result<()>> {
        Poll::Ready(shut_down(self.socket.get_ref().close()))
    }
}

impl<T: StreamSocket> GatotkacaAsyncRead for Stream<T> {
    fn poll_read(mut self: Pin<&mut Self>, cx: &mut Context<'_>, buf: &mut [u8]) -> Poll<io::Result<usize>> {
        Pin::new(&mut self.read).poll_read(cx, buf)
    }
}

impl<T: StreamSocket> GatotkacaAsyncWrite for Stream<T> {
    fn poll_write(mut self: Pin<&mut Self>, cx: &mut Context<'_>, buf: &[u8]) -> Poll<io::Result<usize>> {
        Pin::new(&mut self.write).poll_write(cx, buf)
    }

    fn poll_write_vectored(mut self: Pin<&mut Self>, cx: &mut Context<'_>, bufs: &[IoSlice<'_>]) -> Poll<io::Result<usize>> {
        Pin::new(&mut self.write).poll_write_vectored(cx, bufs)
    }

    fn is_write_vectored(&self) -> bool {
        true
    }

    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.write).poll_flush(cx)
    }

    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.write).poll_shutdown(cx)
    }
}

impl<T: StreamSocket> GatotkacaStreamRead for ReadHalf<T> {
    async fn read(&mut self, mut buf: Vec<u8>) -> (io::Result<usize>, Vec<u8>) {
        // At once, says the interface, and without making room.
        if buf.len() == buf.capacity() {
            return (Ok(0), buf);
        }
        (self.read_buf(&mut buf).await, buf)
    }
}

impl<T: StreamSocket> GatotkacaStreamRead for Stream<T> {
    async fn read(&mut self, buf: Vec<u8>) -> (io::Result<usize>, Vec<u8>) {
        self.read.read(buf).await
    }
}

// The owned-buffer writes keep the interface's defaults: they write from the buffer itself.
impl<T: StreamSocket> GatotkacaStreamWrite for WriteHalf<T> {
    type File = File;
}

impl<T: StreamSocket> GatotkacaStreamWrite for Stream<T> {
    type File = File;
}

impl<T: StreamSocket> GatotkacaStream for Stream<T> {
    type ReadHalf = ReadHalf<T>;
    type WriteHalf = WriteHalf<T>;

    fn into_split(self) -> (ReadHalf<T>, WriteHalf<T>) {
        (self.read, self.write)
    }
}

impl GatotkacaTcpStream for TcpStream {
    fn local_addr(&self) -> io::Result<SocketAddr> {
        self.get_ref().local_addr()
    }

    fn peer_addr(&self) -> io::Result<SocketAddr> {
        self.get_ref().peer_addr()
    }

    fn set_nodelay(&self, nodelay: bool) -> io::Result<()> {
        self.get_ref().set_nodelay(nodelay)
    }

    fn nodelay(&self) -> io::Result<bool> {
        self.get_ref().nodelay()
    }
}

#[cfg(unix)]
impl GatotkacaUnixStream for UnixStream {
    fn local_addr(&self) -> io::Result<UnixSocketAddr> {
        self.get_ref().local_addr()
    }

    fn peer_addr(&self) -> io::Result<UnixSocketAddr> {
        self.get_ref().peer_addr()
    }

    fn peer_cred(&self) -> io::Result<UnixCredentials> {
        adaptif_gatotkaca_snap_io::peer_credentials(self.get_ref())
    }
}

impl<T: Socket + fmt::Debug> fmt::Debug for Stream<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.get_ref().fmt(f)
    }
}

impl<T: Socket + fmt::Debug> fmt::Debug for ReadHalf<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_tuple("ReadHalf").field(self.socket.get_ref()).finish()
    }
}

impl<T: Socket + fmt::Debug> fmt::Debug for WriteHalf<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_tuple("WriteHalf").field(self.socket.get_ref()).finish()
    }
}

// ===== datagrams =====

/// A datagram socket.
#[derive(Debug)]
pub struct Datagram<T: Socket>(Async<T>);

/// A UDP socket.
pub type UdpSocket = Datagram<std::net::UdpSocket>;
/// A Unix-domain datagram socket.
#[cfg(unix)]
pub type UnixDatagram = Datagram<std::os::unix::net::UnixDatagram>;

/// Both kinds have the same calls; only the addresses, and the names std gives the calls that take one, differ.
macro_rules! datagram {
    ($socket:ty, $addr:ty, $connect:expr, $send_to:expr, $recv:path, $recv_from:path) => {
        impl Datagram<$socket> {
            /// Receives one datagram from the connected peer into the free room of `buf`, behind what it holds, and returns its length. What is
            /// longer than the room is cut, so `reserve` first: a `BytesMut` or a `Vec` without room makes a little.
            ///
            /// The room need not be initialized: into a `BytesMut` nothing is copied.
            ///
            /// # Errors
            ///
            /// The system's error. `buf` is as it was then.
            pub async fn recv_buf(&self, buf: &mut impl BufMut) -> io::Result<usize> {
                proceed().await;
                self.0.read_with(|socket| $recv(socket, buf)).await
            }

            /// As [`recv_buf`](Self::recv_buf), from anybody, with the sender.
            ///
            /// # Errors
            ///
            /// As [`recv_buf`](Self::recv_buf).
            pub async fn recv_buf_from(&self, buf: &mut impl BufMut) -> io::Result<(usize, $addr)> {
                proceed().await;
                self.0.read_with(|socket| $recv_from(socket, buf)).await
            }
        }

        impl GatotkacaDatagramSocket for Datagram<$socket> {
            type Addr = $addr;

            fn local_addr(&self) -> io::Result<$addr> {
                self.0.get_ref().local_addr()
            }

            fn peer_addr(&self) -> io::Result<$addr> {
                self.0.get_ref().peer_addr()
            }

            async fn connect<'a>(&'a self, addr: &'a $addr) -> io::Result<()> {
                $connect(self.0.get_ref(), addr)
            }

            async fn send_to<'a>(&'a self, buf: Vec<u8>, addr: &'a $addr) -> (io::Result<usize>, Vec<u8>) {
                proceed().await;
                (self.0.write_with(|socket| $send_to(socket, &buf, addr)).await, buf)
            }

            async fn recv_from(&self, mut buf: Vec<u8>) -> (io::Result<(usize, $addr)>, Vec<u8>) {
                proceed().await;
                (self.0.read_with(|socket| with_spare(&mut buf, |spare| $recv_from(socket, spare))).await, buf)
            }

            async fn send_bytes_to<'a>(&'a self, buf: Bytes, addr: &'a $addr) -> (io::Result<usize>, Bytes) {
                proceed().await;
                (self.0.write_with(|socket| $send_to(socket, &buf, addr)).await, buf)
            }

            async fn send_bytes(&self, buf: Bytes) -> (io::Result<usize>, Bytes) {
                proceed().await;
                (self.0.write_with(|socket| socket.send(&buf)).await, buf)
            }

            async fn send(&self, buf: Vec<u8>) -> (io::Result<usize>, Vec<u8>) {
                proceed().await;
                (self.0.write_with(|socket| socket.send(&buf)).await, buf)
            }

            async fn recv(&self, mut buf: Vec<u8>) -> (io::Result<usize>, Vec<u8>) {
                proceed().await;
                (self.0.read_with(|socket| with_spare(&mut buf, |spare| $recv(socket, spare))).await, buf)
            }
        }
    };
}

datagram!(
    std::net::UdpSocket,
    SocketAddr,
    |socket: &std::net::UdpSocket, addr: &SocketAddr| socket.connect(addr),
    |socket: &std::net::UdpSocket, buf: &[u8], addr: &SocketAddr| socket.send_to(buf, addr),
    recv_cut,
    recv_from_cut
);
#[cfg(unix)]
datagram!(
    std::os::unix::net::UnixDatagram,
    UnixSocketAddr,
    std::os::unix::net::UnixDatagram::connect_addr,
    std::os::unix::net::UnixDatagram::send_to_addr,
    recv_buf,
    recv_buf_from_unix
);
