//! Streams.

use std::fmt;
use std::future::poll_fn;
use std::io::{self, IoSlice, IoSliceMut, Read, Write};
use std::marker::PhantomData;
use std::net::{Shutdown, SocketAddr, ToSocketAddrs};
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll, ready};
use std::time::Duration;

use adaptif_gatotkaca_runtime::bytes::BufMut;
use adaptif_gatotkaca_runtime::net::{
    GatotkacaAsyncRead, GatotkacaAsyncWrite, GatotkacaStream, GatotkacaStreamRead, GatotkacaStreamWrite, GatotkacaTcpStream,
};
#[cfg(unix)]
use adaptif_gatotkaca_runtime::net::{GatotkacaUnixStream, UnixCredentials, UnixSocketAddr};
use adaptif_gatotkaca_snap_contracts::socket::SocketOptions;
use adaptif_gatotkaca_snap_io::{Async, Ready, Socket, open_tcp, recv_buf};
#[cfg(unix)]
use adaptif_gatotkaca_snap_io::{open_unix, start_unix};

use super::shape::{AsInterface, AsStd, Shape};
#[cfg(unix)]
use super::shared::Pauses;
use super::shared::{Direction, Shared, within};
use super::{as_std, limited, no_address, socket};
use crate::budget;
use crate::fs::File;
use crate::handle::SnapHandle;

mod sealed {
    use super::{Read, Shutdown, Socket, Write, io};

    /// A socket that is a stream of bytes.
    pub trait StreamSocket: Socket {
        fn reader(&self) -> impl Read;
        fn writer(&self) -> impl Write;
        fn close(&self) -> io::Result<()>;
    }

    impl StreamSocket for std::net::TcpStream {
        fn reader(&self) -> impl Read {
            self
        }
        fn writer(&self) -> impl Write {
            self
        }
        fn close(&self) -> io::Result<()> {
            self.shutdown(Shutdown::Write)
        }
    }

    #[cfg(unix)]
    impl StreamSocket for std::os::unix::net::UnixStream {
        fn reader(&self) -> impl Read {
            self
        }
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
    socket: Arc<Shared<T>>,
    /// What a poll waits for. Of this value alone: another half or stream on the same socket waits on its own.
    waiting: Option<Ready>,
}

/// The half of a stream that writes.
pub struct WriteHalf<T: Socket> {
    socket: Arc<Shared<T>>,
    waiting: Option<Ready>,
}

/// A connection.
///
/// A task can read while another writes, each with a handle of its own ([`Clone`]), or with a half of it
/// ([`into_split`](GatotkacaStream::into_split)).
pub struct Stream<T: Socket, S: Shape = AsStd> {
    read: ReadHalf<T>,
    write: WriteHalf<T>,
    shape: PhantomData<fn() -> S>,
}

/// A TCP connection: [`std::net::TcpStream`].
pub type TcpStream = Stream<std::net::TcpStream>;
/// A Unix-domain connection: [`std::os::unix::net::UnixStream`].
#[cfg(unix)]
pub type UnixStream = Stream<std::os::unix::net::UnixStream>;

impl<T: Socket, S: Shape> Stream<T, S> {
    pub(super) fn with(socket: Arc<Shared<T>>) -> Self {
        Self { read: ReadHalf { socket: socket.clone(), waiting: None }, write: WriteHalf { socket, waiting: None }, shape: PhantomData }
    }

    fn shared(&self) -> &Arc<Shared<T>> {
        &self.read.socket
    }

    fn into_shared(self) -> Arc<Shared<T>> {
        drop(self.write);
        self.read.socket
    }

    /// A stream on a connected socket.
    pub fn new(socket: Async<T>) -> Self {
        socket.into()
    }

    /// The socket itself, out of the reactor. It stays non-blocking. See also `into_std`, which gives the stream back instead of an error.
    ///
    /// # Errors
    ///
    /// If there is another handle of the socket.
    pub fn into_socket(self) -> io::Result<T> {
        Arc::into_inner(self.into_shared()).map(Shared::into_inner).ok_or_else(|| io::Error::other("the socket is in use elsewhere"))
    }
}

socket! { Stream:
    std::net::TcpStream, SocketAddr;
    #[cfg(unix)]
    std::os::unix::net::UnixStream, UnixSocketAddr;
}
limited! { Stream:
    std::net::TcpStream, SocketAddr;
    #[cfg(unix)]
    std::os::unix::net::UnixStream, UnixSocketAddr;
}

// ===== as in the standard library =====

/// The error of a call for whose limit of time the system has none, as it does not wait.
fn would_block() -> io::Error {
    io::ErrorKind::WouldBlock.into()
}

fn timed_out() -> io::Error {
    io::Error::new(io::ErrorKind::TimedOut, "connection timed out")
}

/// The limit of a connect is that of a send, as with `connect(2)`.
macro_rules! connect_limit {
    ($socket:ident, $options:ident) => {
        if $options.is_empty() { None } else { $socket.write_timeout()? }
    };
}

impl TcpStream {
    /// Connects to the first of the addresses that takes the connection, as in the standard library. The `options` are set before it connects. With a
    /// [`send_timeout`](SocketOptions::send_timeout) among them it tries each address for no longer than that, and ends with `WouldBlock` then.
    ///
    /// # Errors
    ///
    /// The system's error for the last address, `InvalidInput` without one.
    pub async fn connect(handle: &SnapHandle, address: impl ToSocketAddrs, options: &SocketOptions) -> io::Result<Self> {
        let mut failed = no_address();
        for address in address.to_socket_addrs()? {
            match Self::connect_to(handle, address, options).await {
                Ok(stream) => return Ok(stream),
                Err(error) => failed = error,
            }
        }
        Err(failed)
    }

    async fn connect_to(handle: &SnapHandle, address: SocketAddr, options: &SocketOptions) -> io::Result<Self> {
        let socket = open_tcp(address, options)?;
        let limit = connect_limit!(socket, options);
        let connecting = Async::connect_opened(handle.reactor(), socket, address);
        Self::made(within(handle.reactor(), limit, would_block, connecting).await?, options)
    }

    /// Connects within `limit`, or ends with `TimedOut`, as in the standard library. A `send_timeout` among the `options` is only for the sends
    /// then.
    ///
    /// # Errors
    ///
    /// The system's error, `TimedOut`, or `InvalidInput` for a limit of zero.
    pub async fn connect_timeout(handle: &SnapHandle, address: &SocketAddr, limit: Duration, options: &SocketOptions) -> io::Result<Self> {
        if limit.is_zero() {
            return Err(io::Error::new(io::ErrorKind::InvalidInput, "cannot set a 0 duration timeout"));
        }
        let connecting = Async::connect_opened(handle.reactor(), open_tcp(*address, options)?, *address);
        Self::made(within(handle.reactor(), Some(limit), timed_out, connecting).await?, options)
    }

    /// As [`read`](Self::read), but what came stays for the next read.
    ///
    /// # Errors
    ///
    /// As [`read`](Self::read).
    pub async fn peek(&self, buf: &mut [u8]) -> io::Result<usize> {
        self.shared().run(Direction::Read, |socket| socket.peek(buf)).await
    }

    as_std! { std::net::TcpStream:
        shutdown(how: Shutdown) -> ();
        set_nodelay(nodelay: bool) -> ();
        nodelay() -> bool;
        set_ttl(ttl: u32) -> ();
        ttl() -> u32;
    }

    /// The method [`set_quickack`](std::os::linux::net::TcpStreamExt::set_quickack) of the standard library.
    ///
    /// # Errors
    ///
    /// The system's error.
    #[cfg(target_os = "linux")]
    pub fn set_quickack(&self, quickack: bool) -> io::Result<()> {
        std::os::linux::net::TcpStreamExt::set_quickack(self.get_ref(), quickack)
    }

    /// The method [`quickack`](std::os::linux::net::TcpStreamExt::quickack) of the standard library.
    ///
    /// # Errors
    ///
    /// The system's error.
    #[cfg(target_os = "linux")]
    pub fn quickack(&self) -> io::Result<bool> {
        std::os::linux::net::TcpStreamExt::quickack(self.get_ref())
    }
}

#[cfg(unix)]
impl UnixStream {
    /// Connects to the socket at `path`: see [`connect_addr`](Self::connect_addr).
    ///
    /// # Errors
    ///
    /// The system's error, `InvalidInput` for a path that is too long.
    pub async fn connect(handle: &SnapHandle, path: impl AsRef<std::path::Path>, options: &SocketOptions) -> io::Result<Self> {
        Self::connect_addr(handle, &UnixSocketAddr::from_pathname(path)?, options).await
    }

    /// Connects to `address`, such as an abstract one. As in the standard library it waits if the listener has as many connections waiting as it takes.
    /// Nothing tells when it has room again, so this looks every few milliseconds. The `options` are set before. With a
    /// [`send_timeout`](SocketOptions::send_timeout) among them it waits no longer than that, and ends with `WouldBlock` then.
    ///
    /// # Errors
    ///
    /// The system's error.
    pub async fn connect_addr(handle: &SnapHandle, address: &UnixSocketAddr, options: &SocketOptions) -> io::Result<Self> {
        let (reactor, socket) = (handle.reactor(), open_unix(options)?);
        let connecting = async {
            let mut pauses = Pauses::default();
            loop {
                match start_unix(&socket, address) {
                    Err(error) if error.kind() == io::ErrorKind::WouldBlock => pauses.pause(reactor).await?,
                    result => return result,
                }
            }
        };
        within(reactor, connect_limit!(socket, options), would_block, connecting).await?;
        Self::made(Async::from_nonblocking(reactor, socket)?, options)
    }

    /// Two sockets that are connected to each other, without a name.
    ///
    /// # Errors
    ///
    /// The system's error.
    pub fn pair(handle: &SnapHandle) -> io::Result<(Self, Self)> {
        let (one, other) = std::os::unix::net::UnixStream::pair()?;
        Ok((Async::new(handle.reactor(), one)?.into(), Async::new(handle.reactor(), other)?.into()))
    }

    as_std! { std::os::unix::net::UnixStream: shutdown(how: Shutdown) -> (); }
}

impl<T: StreamSocket> Stream<T> {
    /// A socket that was just connected with `options`, among which can be limits of time.
    fn made(socket: Async<T>, options: &SocketOptions) -> io::Result<Self> {
        let shared = Shared::new(socket);
        if !options.is_empty() {
            shared.adopt_limits()?;
        }
        Ok(Self::with(Arc::new(shared)))
    }

    /// Receives what is there, or waits for something, as `Read::read`. Returns how many bytes came, 0 once the peer has ended the stream.
    ///
    /// # Errors
    ///
    /// The system's error, `WouldBlock` once a limit of time is over or in non-blocking mode.
    pub async fn read(&self, buf: &mut [u8]) -> io::Result<usize> {
        self.shared().run(Direction::Read, |socket| socket.reader().read(buf)).await
    }

    /// As [`read`](Self::read) into several buffers, each after the one before is full, as `Read::read_vectored`.
    ///
    /// # Errors
    ///
    /// As [`read`](Self::read).
    pub async fn read_vectored(&self, bufs: &mut [IoSliceMut<'_>]) -> io::Result<usize> {
        self.shared().run(Direction::Read, |socket| socket.reader().read_vectored(bufs)).await
    }

    /// Fills all of `buf`, as `Read::read_exact`. What came before an error is in the buffer, and nothing tells how much that was.
    ///
    /// # Errors
    ///
    /// As [`read`](Self::read), and `UnexpectedEof` if the stream ends before. A limit of time is for each read.
    pub async fn read_exact(&self, mut buf: &mut [u8]) -> io::Result<()> {
        while !buf.is_empty() {
            match self.read(buf).await {
                Ok(0) => return Err(io::Error::new(io::ErrorKind::UnexpectedEof, "failed to fill whole buffer")),
                Ok(read) => buf = &mut buf[read..],
                Err(error) if error.kind() == io::ErrorKind::Interrupted => {}
                Err(error) => return Err(error),
            }
        }
        Ok(())
    }

    /// Appends all that comes until the stream ends, as `Read::read_to_end`. Returns how much that was. What came before an error is in the
    /// buffer.
    ///
    /// # Errors
    ///
    /// As [`read`](Self::read). A limit of time is for each read.
    pub async fn read_to_end(&self, buf: &mut Vec<u8>) -> io::Result<usize> {
        /// Room for more than the 64 bytes that a full `Vec` makes by itself. It at least doubles.
        const MORE: usize = 8 * 1024;
        let before = buf.len();
        loop {
            if buf.len() == buf.capacity() {
                buf.reserve(MORE);
            }
            match self.read_buf(buf).await {
                Ok(0) => return Ok(buf.len() - before),
                Ok(_) => {}
                Err(error) if error.kind() == io::ErrorKind::Interrupted => {}
                Err(error) => return Err(error),
            }
        }
    }

    /// Sends as much of `buf` as there is room for, or waits for some, as `Write::write` of a non-blocking socket. Returns how much was taken.
    ///
    /// # Errors
    ///
    /// The system's error, `WouldBlock` once a limit of time is over or in non-blocking mode.
    pub async fn write(&self, buf: &[u8]) -> io::Result<usize> {
        self.shared().run(Direction::Write, |socket| socket.writer().write(buf)).await
    }

    /// As [`write`](Self::write), from several buffers one after the other, as `Write::write_vectored`.
    ///
    /// # Errors
    ///
    /// As [`write`](Self::write).
    pub async fn write_vectored(&self, bufs: &[IoSlice<'_>]) -> io::Result<usize> {
        self.shared().run(Direction::Write, |socket| socket.writer().write_vectored(bufs)).await
    }

    /// Sends all of `buf`, as `Write::write_all`. After an error nothing tells how much was taken.
    ///
    /// # Errors
    ///
    /// As [`write`](Self::write), and `WriteZero` if nothing is taken any more. A limit of time is for each write.
    pub async fn write_all(&self, mut buf: &[u8]) -> io::Result<()> {
        while !buf.is_empty() {
            match self.write(buf).await {
                Ok(0) => return Err(io::Error::new(io::ErrorKind::WriteZero, "failed to write whole buffer")),
                Ok(written) => buf = &buf[written..],
                Err(error) if error.kind() == io::ErrorKind::Interrupted => {}
                Err(error) => return Err(error),
            }
        }
        Ok(())
    }
}

// ===== as in the runtime interface =====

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
        budgeted(cx, |cx| self.socket.poll_with(Direction::Read, &mut self.waiting, cx, |socket| recv_buf(socket, buf)))
    }
}

impl<T: StreamSocket, S: Shape> Stream<T, S> {
    /// As [`ReadHalf::read_buf`], with the limit of time and the mode of the socket.
    ///
    /// # Errors
    ///
    /// The system's error, `WouldBlock` once a limit of time is over or in non-blocking mode. `buf` is as it was then.
    pub async fn read_buf(&self, buf: &mut impl BufMut) -> io::Result<usize> {
        self.shared().run(Direction::Read, |socket| recv_buf(socket, buf)).await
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
        budgeted(cx, |cx| this.socket.poll_with(Direction::Write, &mut this.waiting, cx, |socket| socket.writer().write(buf)))
    }

    fn poll_write_vectored(mut self: Pin<&mut Self>, cx: &mut Context<'_>, bufs: &[IoSlice<'_>]) -> Poll<io::Result<usize>> {
        let this = &mut *self;
        budgeted(cx, |cx| this.socket.poll_with(Direction::Write, &mut this.waiting, cx, |socket| socket.writer().write_vectored(bufs)))
    }

    fn is_write_vectored(&self) -> bool {
        true
    }

    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        let this = &mut *self;
        this.socket.poll_with(Direction::Write, &mut this.waiting, cx, |socket| socket.writer().flush())
    }

    fn poll_shutdown(self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<io::Result<()>> {
        Poll::Ready(shut_down(self.socket.socket.get_ref().close()))
    }
}

impl<T: StreamSocket, S: Shape> GatotkacaAsyncRead for Stream<T, S> {
    fn poll_read(mut self: Pin<&mut Self>, cx: &mut Context<'_>, buf: &mut [u8]) -> Poll<io::Result<usize>> {
        Pin::new(&mut self.read).poll_read(cx, buf)
    }
}

impl<T: StreamSocket, S: Shape> GatotkacaAsyncWrite for Stream<T, S> {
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

impl<T: StreamSocket, S: Shape> GatotkacaStreamRead for Stream<T, S> {
    async fn read(&mut self, buf: Vec<u8>) -> (io::Result<usize>, Vec<u8>) {
        GatotkacaStreamRead::read(&mut self.read, buf).await
    }
}

// The owned-buffer writes keep the interface's defaults: they write from the buffer itself.
impl<T: StreamSocket> GatotkacaStreamWrite for WriteHalf<T> {
    type File = File;
}

impl<T: StreamSocket, S: Shape> GatotkacaStreamWrite for Stream<T, S> {
    type File = File;
}

impl<T: StreamSocket, S: Shape> GatotkacaStream for Stream<T, S> {
    type ReadHalf = ReadHalf<T>;
    type WriteHalf = WriteHalf<T>;

    fn into_split(self) -> (ReadHalf<T>, WriteHalf<T>) {
        (self.read, self.write)
    }
}

impl<S: Shape> GatotkacaTcpStream for Stream<std::net::TcpStream, S> {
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
impl<S: Shape> GatotkacaUnixStream for Stream<std::os::unix::net::UnixStream, S> {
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

impl<T: Socket + fmt::Debug> fmt::Debug for ReadHalf<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_tuple("ReadHalf").field(self.socket.socket.get_ref()).finish()
    }
}

impl<T: Socket + fmt::Debug> fmt::Debug for WriteHalf<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_tuple("WriteHalf").field(self.socket.socket.get_ref()).finish()
    }
}
