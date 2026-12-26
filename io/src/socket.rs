//! Non-blocking sockets. Adapted from async-io's `Async` and async-net's streams.

use std::future::{Future, poll_fn};
use std::io;
use std::net::{SocketAddr, TcpListener, TcpStream, UdpSocket};
#[cfg(unix)]
use std::os::unix::net::{SocketAddr as UnixSocketAddr, UnixDatagram, UnixListener, UnixStream};
use std::pin::{Pin, pin};
use std::sync::Arc;
use std::task::{Context, Poll, ready};

use crate::reactors::Reactors;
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
pub trait Socket: Sealed + Send + Sync + 'static {}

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

/// Takes its source out of its reactor when dropped.
#[derive(Debug)]
struct Registered {
    reactors: Arc<Reactors>,
    source: Arc<Source>,
}

impl Drop for Registered {
    fn drop(&mut self) {
        self.source.remove(&self.reactors);
    }
}

/// A non-blocking socket of a runtime's reactors. It joins one of them at its first wait: that of the thread that polls then.
#[derive(Debug)]
pub struct Async<T: Socket> {
    /// Declared before the socket, so dropped before it: a closed descriptor is never in the poller.
    registered: Registered,
    io: T,
}

impl<T: Socket> Async<T> {
    /// Makes the socket non-blocking. No poller hears of it before its first wait, whose error it is if the poller refuses it.
    ///
    /// # Errors
    ///
    /// The system's error, or that the reactors are stopped.
    pub fn new(reactors: &Arc<Reactors>, io: T) -> io::Result<Self> {
        io.set_nonblocking()?;
        Self::new_nonblocking(reactors, io)
    }

    /// For a socket that is non-blocking already.
    pub(crate) fn new_nonblocking(reactors: &Arc<Reactors>, io: T) -> io::Result<Self> {
        if reactors.is_stopped() {
            return Err(crate::Stopped.into());
        }
        // SAFETY: the descriptor belongs to `io`, which this value keeps open, and never replaces, until `registered` has taken the source
        // out: that field is dropped first, also in `into_inner`. Only std's sockets are allowed, and their shared methods do not change it.
        let source = unsafe { Source::new(io.raw()) };
        Ok(Self { registered: Registered { reactors: reactors.clone(), source }, io })
    }

    /// The socket itself, for calls that do not wait.
    pub fn get_ref(&self) -> &T {
        &self.io
    }

    /// Takes the socket out of its reactor. It stays non-blocking.
    pub fn into_inner(self) -> T {
        let Self { registered, io } = self;
        drop(registered);
        io
    }

    /// Completes once the socket may be readable. The future may outlive the borrow; if the socket goes first it ends with an error.
    pub fn readable(&self) -> Ready {
        Ready::new(self.registered.reactors.clone(), self.registered.source.clone(), READ)
    }

    /// Completes once the socket may be writable.
    pub fn writable(&self) -> Ready {
        Ready::new(self.registered.reactors.clone(), self.registered.source.clone(), WRITE)
    }

    /// As [`readable`](Self::readable), for a single task: only the last one to poll is kept.
    pub fn poll_readable(&self, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        self.registered.source.poll_ready(&self.registered.reactors, READ, cx)
    }

    /// As [`writable`](Self::writable), for a single task.
    pub fn poll_writable(&self, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        self.registered.source.poll_ready(&self.registered.reactors, WRITE, cx)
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
            let Registered { reactors, source } = &self.registered;
            let ready = waiting.get_or_insert_with(|| Ready::new(reactors.clone(), source.clone(), direction));
            let result = ready!(Pin::new(ready).poll(cx));
            *waiting = None;
            result?;
        }
    }
}

/// Waits for one wake-up, and then takes it that the source is ready: the operation will tell.
async fn optimistic(ready: Ready) -> io::Result<()> {
    let mut ready = pin!(ready);
    let mut polled = false;
    poll_fn(|cx| if std::mem::replace(&mut polled, true) { Poll::Ready(Ok(())) } else { ready.as_mut().poll(cx) }).await
}

impl Async<TcpListener> {
    /// The next connection.
    ///
    /// # Errors
    ///
    /// The error of the call, or of the reactor.
    pub async fn accept(&self) -> io::Result<(Async<TcpStream>, SocketAddr)> {
        let (stream, addr) = self.read_with(TcpListener::accept).await?;
        Ok((Async::new(&self.registered.reactors, stream)?, addr))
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
        Ok((Async::new(&self.registered.reactors, stream)?, addr))
    }
}
