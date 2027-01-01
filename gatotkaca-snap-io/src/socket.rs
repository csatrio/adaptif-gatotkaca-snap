//! Non-blocking sockets. Adapted from async-io's `Async` and async-net's streams.

use std::future::{Future, poll_fn};
use std::io;
use std::net::{SocketAddr, TcpListener, TcpStream, UdpSocket};
#[cfg(unix)]
use std::os::unix::net::{SocketAddr as UnixSocketAddr, UnixDatagram, UnixListener, UnixStream};
use std::pin::{Pin, pin};
use std::sync::Arc;
use std::task::{Context, Poll, ready};

use crate::reactor::Reactor;
use crate::source::{READ, Ready, Source, WRITE};
use crate::sys;

mod sealed {
    use adaptif_gatotkaca_runtime::readiness::RawSource;

    /// Only std's sockets: a type of the caller's could change its descriptor behind the reactor's back.
    pub trait Sealed {
        fn raw(&self) -> RawSource;
        fn set_nonblocking(&self) -> std::io::Result<()>;
    }
}
use sealed::Sealed;

/// The sockets of std that [`Async`] takes.
pub trait Socket: Sealed + crate::options::AsSocketHandle + Send + Sync + 'static {}

macro_rules! sockets {
    ($($(#[$cfg:meta])* $socket:ty),*) => {$(
        $(#[$cfg])*
        impl Sealed for $socket {
            fn raw(&self) -> adaptif_gatotkaca_runtime::readiness::RawSource {
                sys::raw(self)
            }
            fn set_nonblocking(&self) -> io::Result<()> {
                <$socket>::set_nonblocking(self, true)
            }
        }
        $(#[$cfg])*
        impl Socket for $socket {}
    )*};
}
sockets!(
    TcpListener,
    TcpStream,
    UdpSocket,
    #[cfg(unix)]
    UnixListener,
    #[cfg(unix)]
    UnixStream,
    #[cfg(unix)]
    UnixDatagram
);

/// Takes its source out of the reactor when dropped.
#[derive(Debug)]
struct Registered {
    reactor: Arc<Reactor>,
    source: Arc<Source>,
}

impl Drop for Registered {
    fn drop(&mut self) {
        self.reactor.remove_io(&self.source);
    }
}

/// A non-blocking socket in a reactor.
#[derive(Debug)]
pub struct Async<T: Socket> {
    /// Declared before the socket, so dropped before it: a closed descriptor is never in the poller.
    registered: Registered,
    io: T,
}

impl<T: Socket> Async<T> {
    /// Makes the socket non-blocking and adds it to the reactor.
    ///
    /// # Errors
    ///
    /// The system's error, for example if the same socket is there already.
    pub fn new(reactor: &Arc<Reactor>, io: T) -> io::Result<Self> {
        io.set_nonblocking()?;
        Self::from_nonblocking(reactor, io)
    }

    /// As [`new`](Self::new), for a socket that is non-blocking already. One that is not would block the threads that use it.
    ///
    /// # Errors
    ///
    /// As [`new`](Self::new).
    pub fn from_nonblocking(reactor: &Arc<Reactor>, io: T) -> io::Result<Self> {
        let raw = io.raw();
        // SAFETY: `raw` belongs to `io`, which this value keeps open, and never replaces, until `registered` has taken the source out: that
        // field is dropped first, also in `into_inner`. Only std's sockets are allowed, and their shared methods do not change it.
        let source = reactor.insert_io(|key| unsafe { Source::new(raw, key) })?;
        Ok(Self { registered: Registered { reactor: reactor.clone(), source }, io })
    }

    /// The socket itself, for calls that do not wait.
    pub fn get_ref(&self) -> &T {
        &self.io
    }

    /// The reactor it is in.
    pub fn reactor(&self) -> &Arc<Reactor> {
        &self.registered.reactor
    }

    /// Takes the socket out of the reactor. It stays non-blocking.
    pub fn into_inner(self) -> T {
        let Self { registered, io } = self;
        drop(registered);
        io
    }

    /// Completes once the socket may be readable. The future may outlive the borrow; if the socket goes first it ends with an error.
    pub fn readable(&self) -> Ready {
        Ready::new(self.registered.reactor.clone(), self.registered.source.clone(), READ)
    }

    /// Completes once the socket may be writable.
    pub fn writable(&self) -> Ready {
        Ready::new(self.registered.reactor.clone(), self.registered.source.clone(), WRITE)
    }

    /// As [`readable`](Self::readable), for a single task: only the last one to poll is kept.
    pub fn poll_readable(&self, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        self.registered.source.poll_ready(&self.registered.reactor, READ, cx)
    }

    /// As [`writable`](Self::writable), for a single task.
    pub fn poll_writable(&self, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        self.registered.source.poll_ready(&self.registered.reactor, WRITE, cx)
    }

    /// Tries `op`, and again after each time the socket may be readable, until it does not say `WouldBlock`.
    ///
    /// # Errors
    ///
    /// The error of `op`, or of the reactor.
    pub async fn read_with<R>(&self, mut op: impl FnMut(&T) -> io::Result<R>) -> io::Result<R> {
        loop {
            match op(&self.io) {
                Err(error) if error.kind() == io::ErrorKind::WouldBlock => {}
                result => return result,
            }
            optimistic(self.readable()).await?;
        }
    }

    /// Tries `op`, and again after each time the socket may be writable, until it does not say `WouldBlock`.
    ///
    /// # Errors
    ///
    /// The error of `op`, or of the reactor.
    pub async fn write_with<R>(&self, mut op: impl FnMut(&T) -> io::Result<R>) -> io::Result<R> {
        loop {
            match op(&self.io) {
                Err(error) if error.kind() == io::ErrorKind::WouldBlock => {}
                result => return result,
            }
            optimistic(self.writable()).await?;
        }
    }

    /// Polls `op` as [`read_with`](Self::read_with) does. `waiting` belongs to the task that calls, and holds what it waits for.
    pub fn poll_read_with<R>(
        &self,
        waiting: &mut Option<Ready>,
        cx: &mut Context<'_>,
        op: impl FnMut(&T) -> io::Result<R>,
    ) -> Poll<io::Result<R>> {
        self.poll_with(READ, waiting, cx, op)
    }

    /// Polls `op` as [`write_with`](Self::write_with) does.
    pub fn poll_write_with<R>(
        &self,
        waiting: &mut Option<Ready>,
        cx: &mut Context<'_>,
        op: impl FnMut(&T) -> io::Result<R>,
    ) -> Poll<io::Result<R>> {
        self.poll_with(WRITE, waiting, cx, op)
    }

    fn poll_with<R>(
        &self,
        direction: usize,
        waiting: &mut Option<Ready>,
        cx: &mut Context<'_>,
        mut op: impl FnMut(&T) -> io::Result<R>,
    ) -> Poll<io::Result<R>> {
        loop {
            match op(&self.io) {
                Err(error) if error.kind() == io::ErrorKind::WouldBlock => {}
                result => {
                    *waiting = None;
                    return Poll::Ready(result);
                }
            }
            let Registered { reactor, source } = &self.registered;
            let ready = waiting.get_or_insert_with(|| Ready::new(reactor.clone(), source.clone(), direction));
            let result = ready!(Pin::new(ready).poll(cx));
            *waiting = None;
            result?;
        }
    }
}

#[cfg(unix)]
impl<T: Socket + std::os::fd::AsFd> std::os::fd::AsFd for Async<T> {
    fn as_fd(&self) -> std::os::fd::BorrowedFd<'_> {
        self.io.as_fd()
    }
}

#[cfg(windows)]
impl<T: Socket + std::os::windows::io::AsSocket> std::os::windows::io::AsSocket for Async<T> {
    fn as_socket(&self) -> std::os::windows::io::BorrowedSocket<'_> {
        self.io.as_socket()
    }
}

/// Waits for one wake-up, and then takes it that the source is ready: the operation will tell.
async fn optimistic(ready: Ready) -> io::Result<()> {
    let mut ready = pin!(ready);
    let mut polled = false;
    poll_fn(|cx| if std::mem::replace(&mut polled, true) { Poll::Ready(Ok(())) } else { ready.as_mut().poll(cx) }).await
}

/// The next connection of a listener, non-blocking whether the listener is or not.
///
/// # Errors
///
/// The system's error, `WouldBlock` if there is none and the listener does not block.
#[cfg(any(target_os = "linux", target_os = "android", target_os = "freebsd"))]
pub fn accept_tcp(listener: &TcpListener) -> io::Result<(TcpStream, SocketAddr)> {
    use std::os::fd::{AsRawFd, FromRawFd, OwnedFd};
    // As std's `accept`, but with one more flag, which saves a call for each connection.
    let flags = libc::SOCK_CLOEXEC | libc::SOCK_NONBLOCK;
    loop {
        // SAFETY: all zeros is a valid `sockaddr_storage`.
        let mut peer: libc::sockaddr_storage = unsafe { std::mem::zeroed() };
        let mut len = size_of::<libc::sockaddr_storage>() as libc::socklen_t;
        // SAFETY: a socket that the borrow keeps open, and pointers to two live locals: room for an address, and the size of that room.
        let raw = unsafe { libc::accept4(listener.as_raw_fd(), (&raw mut peer).cast(), &raw mut len, flags) };
        if raw == -1 {
            let error = io::Error::last_os_error();
            if error.kind() == io::ErrorKind::Interrupted {
                continue;
            }
            return Err(error);
        }
        // SAFETY: a new socket that nobody else has.
        let stream = TcpStream::from(unsafe { OwnedFd::from_raw_fd(raw) });
        return Ok((stream, crate::buf::socket_addr(&peer)?));
    }
}

/// The next connection of a listener, non-blocking whether the listener is or not.
///
/// # Errors
///
/// The system's error, `WouldBlock` if there is none and the listener does not block.
#[cfg(not(any(target_os = "linux", target_os = "android", target_os = "freebsd")))]
pub fn accept_tcp(listener: &TcpListener) -> io::Result<(TcpStream, SocketAddr)> {
    let (stream, addr) = listener.accept()?;
    stream.set_nonblocking(true)?;
    Ok((stream, addr))
}

impl Async<TcpListener> {
    /// The next connection.
    ///
    /// # Errors
    ///
    /// The error of the call, or of the reactor.
    pub async fn accept(&self) -> io::Result<(Async<TcpStream>, SocketAddr)> {
        let (stream, addr) = self.read_with(accept_tcp).await?;
        Ok((Async::from_nonblocking(self.reactor(), stream)?, addr))
    }
}

#[cfg(unix)]
impl Async<UnixListener> {
    /// The next connection.
    ///
    /// # Errors
    ///
    /// The error of the call, or of the reactor.
    pub async fn accept(&self) -> io::Result<(Async<UnixStream>, UnixSocketAddr)> {
        let (stream, addr) = self.read_with(UnixListener::accept).await?;
        Ok((Async::new(&self.registered.reactor, stream)?, addr))
    }
}
