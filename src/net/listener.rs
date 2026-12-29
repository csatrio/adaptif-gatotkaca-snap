//! Listeners.

use std::fmt;
use std::io;
use std::marker::PhantomData;
use std::net::{SocketAddr, ToSocketAddrs};
use std::sync::Arc;
use std::task::{Context, Poll, ready};

use adaptif_gatotkaca_runtime::net::GatotkacaListener;
#[cfg(unix)]
use adaptif_gatotkaca_runtime::net::UnixSocketAddr;
use adaptif_gatotkaca_snap_contracts::socket::SocketOptions;
use adaptif_gatotkaca_snap_io::{Async, Ready, Socket, accept_tcp, listen_tcp};

use super::shape::{AsInterface, AsStd, Shape};
use super::shared::{Direction, Shared};
#[cfg(unix)]
use super::stream::UnixStream;
use super::stream::{Stream, TcpStream};
use super::{as_std, first, socket};
use crate::handle::SnapHandle;

/// A socket that waits for connections.
pub struct Listener<T: Socket, S: Shape = AsStd>(Arc<Shared<T>>, PhantomData<fn() -> S>);

/// A TCP listener: [`std::net::TcpListener`].
pub type TcpListener = Listener<std::net::TcpListener>;
/// A Unix-domain listener: [`std::os::unix::net::UnixListener`].
#[cfg(unix)]
pub type UnixListener = Listener<std::os::unix::net::UnixListener>;

impl<T: Socket, S: Shape> Listener<T, S> {
    fn with(shared: Arc<Shared<T>>) -> Self {
        Self(shared, PhantomData)
    }

    fn shared(&self) -> &Arc<Shared<T>> {
        &self.0
    }

    fn into_shared(self) -> Arc<Shared<T>> {
        self.0
    }

    /// A socket that was just made with `options`, among which can be limits of time.
    fn made(handle: &SnapHandle, socket: T, options: &SocketOptions) -> io::Result<Self> {
        let shared = Shared::new(Async::new(handle.reactor(), socket)?);
        if !options.is_empty() {
            shared.adopt_limits()?;
        }
        Ok(Self::with(Arc::new(shared)))
    }

    /// A connection of this listener. Some systems hand the limits of time on to it.
    fn connection<C: Socket>(&self, stream: Async<C>) -> io::Result<Stream<C, S>> {
        let shared = Shared::new(stream);
        if self.0.has_modes() {
            shared.adopt_limits()?;
        }
        Ok(Stream::with(Arc::new(shared)))
    }
}

socket! { Listener:
    std::net::TcpListener, SocketAddr;
    #[cfg(unix)]
    std::os::unix::net::UnixListener, UnixSocketAddr;
}

impl<S: Shape> Listener<std::net::TcpListener, S> {
    async fn next(&self) -> io::Result<(Stream<std::net::TcpStream, S>, SocketAddr)> {
        let (stream, peer) = self.0.run(Direction::Read, accept_tcp).await?;
        Ok((self.connection(Async::from_nonblocking(self.0.socket.reactor(), stream)?)?, peer))
    }

    fn poll_next(&self, cx: &mut Context<'_>) -> Poll<io::Result<(Stream<std::net::TcpStream, S>, SocketAddr)>> {
        let (stream, peer) = ready!(poll_accept(&self.0.socket, cx, accept_tcp))?;
        Poll::Ready(Ok((self.connection(Async::from_nonblocking(self.0.socket.reactor(), stream)?)?, peer)))
    }
}

#[cfg(unix)]
impl<S: Shape> Listener<std::os::unix::net::UnixListener, S> {
    async fn next(&self) -> io::Result<(Stream<std::os::unix::net::UnixStream, S>, UnixSocketAddr)> {
        let (stream, peer) = self.0.run(Direction::Read, std::os::unix::net::UnixListener::accept).await?;
        Ok((self.connection(Async::new(self.0.socket.reactor(), stream)?)?, peer))
    }

    fn poll_next(&self, cx: &mut Context<'_>) -> Poll<io::Result<(Stream<std::os::unix::net::UnixStream, S>, UnixSocketAddr)>> {
        let (stream, peer) = ready!(poll_accept(&self.0.socket, cx, std::os::unix::net::UnixListener::accept))?;
        Poll::Ready(Ok((self.connection(Async::new(self.0.socket.reactor(), stream)?)?, peer)))
    }
}

fn poll_accept<T: Socket, R>(socket: &Async<T>, cx: &mut Context<'_>, mut accept: impl FnMut(&T) -> io::Result<R>) -> Poll<io::Result<R>> {
    loop {
        match accept(socket.get_ref()) {
            Err(error) if error.kind() == io::ErrorKind::WouldBlock => ready!(socket.poll_readable(cx))?,
            result => return Poll::Ready(result),
        }
    }
}

impl TcpListener {
    /// Listens on the first of the addresses that can be bound, as in the standard library: on unix with `SO_REUSEADDR`, and with port 0 for
    /// any free port. The `options` are set before it is bound, and its connections get most of them too.
    ///
    /// With [`reuse_port`](SocketOptions::reuse_port) each thread can have a listener of its own for the same address.
    ///
    /// # Errors
    ///
    /// The system's error for the last address, `InvalidInput` without one.
    pub fn bind(handle: &SnapHandle, address: impl ToSocketAddrs, options: &SocketOptions) -> io::Result<Self> {
        Self::made(handle, first(address, |address| listen_tcp(address, options, None))?, options)
    }

    /// Waits for a connection, and returns it with the address of the peer. Dropping the future loses none.
    ///
    /// # Errors
    ///
    /// The system's error. Unlike in the standard library, `WouldBlock` once the `recv_timeout` is over that the options set.
    pub async fn accept(&self) -> io::Result<(TcpStream, SocketAddr)> {
        self.next().await
    }

    /// As [`accept`](Self::accept), for code that polls. Only the last task to poll is woken, and a `recv_timeout` does not count.
    ///
    /// # Errors
    ///
    /// The system's error.
    pub fn poll_accept(&self, cx: &mut Context<'_>) -> Poll<io::Result<(TcpStream, SocketAddr)>> {
        self.poll_next(cx)
    }

    /// The connections that come, one after the other and without an end.
    pub fn incoming(&self) -> Incoming<'_, std::net::TcpListener> {
        Incoming { listener: self }
    }

    as_std! { std::net::TcpListener:
        set_ttl(ttl: u32) -> ();
        ttl() -> u32;
    }
}

#[cfg(unix)]
impl UnixListener {
    /// Listens at `path`, where the socket is created. If something is there, it is the error `AddrInUse`, and nobody removes the path
    /// afterwards, both as in the standard library. The `options` are set before.
    ///
    /// # Errors
    ///
    /// The system's error, `InvalidInput` for a path that is too long.
    pub fn bind(handle: &SnapHandle, path: impl AsRef<std::path::Path>, options: &SocketOptions) -> io::Result<Self> {
        Self::bind_addr(handle, &UnixSocketAddr::from_pathname(path)?, options)
    }

    /// Listens at `address`, such as an abstract one.
    ///
    /// # Errors
    ///
    /// The system's error.
    pub fn bind_addr(handle: &SnapHandle, address: &UnixSocketAddr, options: &SocketOptions) -> io::Result<Self> {
        Self::made(handle, adaptif_gatotkaca_snap_io::listen_unix(address, options, None)?, options)
    }

    /// Waits for a connection, and returns it with the address of the peer, which mostly has no name. Dropping the future loses none.
    ///
    /// # Errors
    ///
    /// As [`TcpListener::accept`].
    pub async fn accept(&self) -> io::Result<(UnixStream, UnixSocketAddr)> {
        self.next().await
    }

    /// As [`TcpListener::poll_accept`].
    ///
    /// # Errors
    ///
    /// The system's error.
    pub fn poll_accept(&self, cx: &mut Context<'_>) -> Poll<io::Result<(UnixStream, UnixSocketAddr)>> {
        self.poll_next(cx)
    }

    /// The connections that come, one after the other and without an end.
    pub fn incoming(&self) -> Incoming<'_, std::os::unix::net::UnixListener> {
        Incoming { listener: self }
    }
}

/// The connections of a listener: see [`TcpListener::incoming`].
#[derive(Debug)]
pub struct Incoming<'a, T: Socket + fmt::Debug> {
    listener: &'a Listener<T>,
}

impl Incoming<'_, std::net::TcpListener> {
    /// The next connection. Never `None`, as in the standard library; after an error the next call tries again.
    pub async fn next(&mut self) -> Option<io::Result<TcpStream>> {
        Some(self.listener.accept().await.map(|(stream, _)| stream))
    }
}

#[cfg(unix)]
impl Incoming<'_, std::os::unix::net::UnixListener> {
    /// The next connection. Never `None`, as in the standard library; after an error the next call tries again.
    pub async fn next(&mut self) -> Option<io::Result<UnixStream>> {
        Some(self.listener.accept().await.map(|(stream, _)| stream))
    }
}

impl<S: Shape> GatotkacaListener for Listener<std::net::TcpListener, S> {
    type Stream = Stream<std::net::TcpStream, S>;
    type Addr = SocketAddr;

    async fn accept(&self) -> io::Result<(Self::Stream, SocketAddr)> {
        self.next().await
    }

    fn local_addr(&self) -> io::Result<SocketAddr> {
        self.get_ref().local_addr()
    }
}

#[cfg(unix)]
impl<S: Shape> GatotkacaListener for Listener<std::os::unix::net::UnixListener, S> {
    type Stream = Stream<std::os::unix::net::UnixStream, S>;
    type Addr = UnixSocketAddr;

    async fn accept(&self) -> io::Result<(Self::Stream, UnixSocketAddr)> {
        self.next().await
    }

    fn local_addr(&self) -> io::Result<UnixSocketAddr> {
        self.get_ref().local_addr()
    }
}
