//! TCP, UDP and Unix-domain sockets: those of the standard library, that let other tasks run while they wait.
//!
//! | Here | In the standard library |
//! |---|---|
//! | [`TcpListener`], [`TcpStream`], [`UdpSocket`] | [`std::net`] |
//! | `UnixListener`, `UnixStream`, `UnixDatagram` | `std::os::unix::net` |
//!
//! They have the methods of the standard library, with the same names, arguments, results and errors. What can wait is `async` here. What cannot,
//! such as `local_addr`, `shutdown` or an option, is the method of the standard library itself. The sockets of `gk-ring-streams`
//! (`adaptif-gatotkaca-iouring`) have the same shape. Besides, they have that of the runtime interface, which [`SnapNet`] makes them for.
//!
//! ```
//! use std::net::Shutdown;
//! use adaptif_gatotkaca_snap::net::{SocketOptions, TcpListener, TcpStream};
//! use adaptif_gatotkaca_snap::{RuntimeConfig, SnapRuntime};
//!
//! let runtime = SnapRuntime::new(&RuntimeConfig::default())?;
//! let handle = &runtime.handle();
//! let greeting = runtime.block_on(async {
//!     let listener = TcpListener::bind(handle, "127.0.0.1:0", &SocketOptions::new())?;
//!     let client = TcpStream::connect(handle, listener.local_addr()?, &SocketOptions::new().tcp_nodelay(true)).await?;
//!     let (server, _address) = listener.accept().await?;
//!     client.write_all(b"hello").await?;
//!     client.shutdown(Shutdown::Write)?;
//!     let mut greeting = Vec::new();
//!     server.read_to_end(&mut greeting).await?;
//!     std::io::Result::Ok(greeting)
//! })?;
//! assert_eq!(greeting, b"hello");
//! # Ok::<(), std::io::Error>(())
//! ```
//!
//! # What is different
//!
//! - What makes a socket takes the runtime's handle as its first argument.
//! - `bind` and `connect` take [`SocketOptions`] as their last argument, and set them before the socket is bound or connected: `reuse_port` needs
//!   that, for example. If one is refused, that is the error, and with several addresses the next one is tried. `SocketOptions::new()` changes
//!   nothing. What is made without an address (`pair`, `unbound`), and `connect` of a socket for messages, takes none: use [`ApplyOptions`] there.
//! - The socket of the system never blocks. So a `write` takes what there is room for and returns how much that was, as with a non-blocking socket of the
//!   standard library, and waits only while there is no room at all. `write_all` sends everything.
//! - [`Clone`] gives another handle of the same socket, for another task. `try_clone` duplicates the file descriptor, as in the standard library.
//! - A future that is dropped before it ended has done nothing, but for those that repeat a call: `read_exact`, `read_to_end` and `write_all`.
//! - `set_read_timeout` and `set_write_timeout` limit each call from its start, and the call ends with `WouldBlock` then, also on Windows. The timers are
//!   those of the thread that polls (`TimerScope::Local`): up to about 2 ms late, and later while the thread computes.
//! - After `set_nonblocking(true)` what would have to wait fails with `WouldBlock` instead. Without it nothing here blocks a thread either.
//! - Limits and that mode are for the calls that are `async`. Whoever polls ([`GatotkacaAsyncRead`], [`GatotkacaAsyncWrite`], and the calls of the
//!   runtime interface for streams, which are built on them) has limits of their own, and never sees such a `WouldBlock`.
//! - An address given as a name is looked up as in the standard library, and that blocks the thread. Look names up with
//!   [`resolve`](GatotkacaNet::resolve) of [`SnapNet`] first.
//!
//! # Two shapes
//!
//! The runtime interface has methods of the same names, but with other arguments: `read` with a `Vec`, for example. So each socket has a [`Shape`], which
//! costs nothing: the types above are [`AsStd`], and those that [`SnapNet`] makes are [`AsInterface`], which leaves out what has a name of the interface. `into()`
//! turns one into the other. Both have the traits of the interface, so generic code takes either.
//!
//! # Other ways to use a socket
//!
//! `read_buf` and `recv_buf` receive into a `BytesMut`, or any other `BufMut`, which need not be initialized. For any other call of the standard library,
//! `readable`, `writable` and their `poll_` forms tell when to try it on the socket from `get_ref`, which never blocks.

mod datagram;
mod listener;
mod shape;
mod shared;
mod stream;

use std::future::Future;
use std::io;
use std::net::{IpAddr, SocketAddr, ToSocketAddrs};

#[cfg(unix)]
use adaptif_gatotkaca_runtime::net::UnixSocketAddr;
#[cfg(doc)]
use adaptif_gatotkaca_runtime::net::{GatotkacaAsyncRead, GatotkacaAsyncWrite};
use adaptif_gatotkaca_runtime::net::{GatotkacaNet, ListenOptions, TlsAcceptError};
use adaptif_gatotkaca_snap_io::{Async, Socket, bind_tcp};

pub use adaptif_gatotkaca_snap_contracts::socket::{Interface, Linger, Refused, SocketOptions};
pub use adaptif_gatotkaca_snap_io::ApplyOptions;

#[cfg(unix)]
pub use datagram::UnixDatagram;
pub use datagram::{Datagram, UdpSocket};
#[cfg(unix)]
pub use listener::UnixListener;
pub use listener::{Incoming, Listener, TcpListener};
pub use shape::{AsInterface, AsStd, Shape};
#[cfg(unix)]
pub use stream::UnixStream;
pub use stream::{ReadHalf, Stream, TcpStream, WriteHalf};

use crate::fs::File;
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
    type TcpListener = Listener<std::net::TcpListener, AsInterface>;
    type TcpStream = Stream<std::net::TcpStream, AsInterface>;
    type UdpSocket = Datagram<std::net::UdpSocket, AsInterface>;
    #[cfg(unix)]
    type UnixListener = Listener<std::os::unix::net::UnixListener, AsInterface>;
    #[cfg(unix)]
    type UnixStream = Stream<std::os::unix::net::UnixStream, AsInterface>;
    #[cfg(unix)]
    type UnixDatagram = Datagram<std::os::unix::net::UnixDatagram, AsInterface>;
    type TlsAcceptor = NoTls;
    type TlsStream = Self::TcpStream;

    async fn bind_tcp(&self, addr: SocketAddr, options: ListenOptions) -> io::Result<Self::TcpListener> {
        let set = if options.reuse_port { SocketOptions::new().reuse_port(true) } else { SocketOptions::new() };
        bind_tcp(&self.0.executor.reactor, addr, &set, options.backlog).map(Listener::from)
    }

    async fn connect_tcp(&self, addr: SocketAddr) -> io::Result<Self::TcpStream> {
        self.connect(addr).await.map(Stream::new)
    }

    async fn bind_udp(&self, addr: SocketAddr) -> io::Result<Self::UdpSocket> {
        self.register(std::net::UdpSocket::bind(addr)?).map(Datagram::from)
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
    async fn bind_unix(&self, addr: &UnixSocketAddr) -> io::Result<Self::UnixListener> {
        check_named(addr)?;
        self.register(std::os::unix::net::UnixListener::bind_addr(addr)?).map(Listener::from)
    }

    #[cfg(unix)]
    async fn connect_unix(&self, addr: &UnixSocketAddr) -> io::Result<Self::UnixStream> {
        Async::<std::os::unix::net::UnixStream>::connect(&self.0.executor.reactor, addr).await.map(Stream::new)
    }

    #[cfg(unix)]
    fn unix_stream_pair(&self) -> io::Result<(Self::UnixStream, Self::UnixStream)> {
        let (left, right) = std::os::unix::net::UnixStream::pair()?;
        Ok((Stream::new(self.register(left)?), Stream::new(self.register(right)?)))
    }

    #[cfg(unix)]
    async fn bind_unix_datagram(&self, addr: &UnixSocketAddr) -> io::Result<Self::UnixDatagram> {
        check_named(addr)?;
        self.register(std::os::unix::net::UnixDatagram::bind_addr(addr)?).map(Datagram::from)
    }

    #[cfg(unix)]
    fn unbound_unix_datagram(&self) -> io::Result<Self::UnixDatagram> {
        self.register(std::os::unix::net::UnixDatagram::unbound()?).map(Datagram::from)
    }

    #[cfg(unix)]
    fn unix_datagram_pair(&self) -> io::Result<(Self::UnixDatagram, Self::UnixDatagram)> {
        let (left, right) = std::os::unix::net::UnixDatagram::pair()?;
        Ok((Datagram::from(self.register(left)?), Datagram::from(self.register(right)?)))
    }

    async fn accept_tls(&self, acceptor: &NoTls, _: Self::TcpStream) -> Result<Self::TcpStream, TlsAcceptError<Self::TcpStream>> {
        match *acceptor {}
    }
}

/// Linux would pick a name of its own for an unnamed address; the interface wants an error.
#[cfg(unix)]
fn check_named(addr: &UnixSocketAddr) -> io::Result<()> {
    if addr.is_unnamed() { Err(io::Error::new(io::ErrorKind::InvalidInput, "cannot bind to an unnamed address")) } else { Ok(()) }
}

/// What `make` returns for the first of the addresses it works for, or the error of the last one, as in the standard library.
fn first<T>(addresses: impl ToSocketAddrs, make: impl Fn(SocketAddr) -> io::Result<T>) -> io::Result<T> {
    let mut failed = no_address();
    for address in addresses.to_socket_addrs()? {
        match make(address) {
            Ok(made) => return Ok(made),
            Err(error) => failed = error,
        }
    }
    Err(failed)
}

/// As the standard library says it.
fn no_address() -> io::Error {
    io::Error::new(io::ErrorKind::InvalidInput, "could not resolve to any addresses")
}

/// Methods that are those of the standard library.
macro_rules! as_std {
    ($std:ty: $($name:ident($($arg:ident: $ty:ty),*) -> $ok:ty;)*) => {$(
        #[doc = concat!("The method [`", stringify!($name), "`](", stringify!($std), "::", stringify!($name), ") of the standard library.")]
        ///
        /// # Errors
        ///
        /// The system's error.
        pub fn $name(&self, $($arg: $ty),*) -> std::io::Result<$ok> {
            self.get_ref().$name($($arg),*)
        }
    )*};
}

/// What a socket has whatever its kind: `$name`, of the types `$std` of the standard library.
macro_rules! socket {
    ($name:ident: $($(#[$cfg:meta])* $std:ty, $addr:ty;)*) => {
        impl<T: Socket, S: Shape> $name<T, S> {
            /// The socket itself, for calls that do not wait. It does not block.
            pub fn get_ref(&self) -> &T {
                self.shared().socket.get_ref()
            }

            /// The socket with its place in the reactor.
            pub fn socket(&self) -> &Async<T> {
                &self.shared().socket
            }

            /// Completes once the socket may be readable: then try a call on [`get_ref`](Self::get_ref), and wait again if it says `WouldBlock`.
            pub fn readable(&self) -> Ready {
                self.socket().readable()
            }

            /// As [`readable`](Self::readable), once it may be writable.
            pub fn writable(&self) -> Ready {
                self.socket().writable()
            }

            /// As [`readable`](Self::readable), for code that polls. Only the last task to poll is woken, whichever handle of the socket it has.
            ///
            /// # Errors
            ///
            /// If the runtime was shut down.
            pub fn poll_readable(&self, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
                self.socket().poll_readable(cx)
            }

            /// As [`poll_readable`](Self::poll_readable), once it may be writable.
            ///
            /// # Errors
            ///
            /// If the runtime was shut down.
            pub fn poll_writable(&self, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
                self.socket().poll_writable(cx)
            }

            /// Whether a call that would have to wait fails with `WouldBlock` instead, as in the standard library. The socket itself never blocks.
            ///
            /// # Errors
            ///
            /// None here.
            pub fn set_nonblocking(&self, nonblocking: bool) -> io::Result<()> {
                self.shared().set_nonblocking(nonblocking);
                Ok(())
            }
        }

        /// A socket in the reactor of its runtime.
        impl<T: Socket, S: Shape> From<Async<T>> for $name<T, S> {
            fn from(socket: Async<T>) -> Self {
                Self::with(Arc::new(Shared::new(socket)))
            }
        }

        /// Another handle of the same socket.
        impl<T: Socket, S: Shape> Clone for $name<T, S> {
            fn clone(&self) -> Self {
                Self::with(self.shared().clone())
            }
        }

        impl<T: Socket + fmt::Debug, S: Shape> fmt::Debug for $name<T, S> {
            fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                self.get_ref().fmt(f)
            }
        }

        /// The same socket in the other shape.
        impl<T: Socket> From<$name<T, AsInterface>> for $name<T, AsStd> {
            fn from(socket: $name<T, AsInterface>) -> Self {
                Self::with(socket.into_shared())
            }
        }

        /// The same socket in the other shape.
        impl<T: Socket> From<$name<T, AsStd>> for $name<T, AsInterface> {
            fn from(socket: $name<T, AsStd>) -> Self {
                Self::with(socket.into_shared())
            }
        }

        #[cfg(unix)]
        impl<T: Socket + std::os::fd::AsFd, S: Shape> std::os::fd::AsFd for $name<T, S> {
            fn as_fd(&self) -> std::os::fd::BorrowedFd<'_> {
                self.get_ref().as_fd()
            }
        }

        #[cfg(unix)]
        impl<T: Socket + std::os::fd::AsRawFd, S: Shape> std::os::fd::AsRawFd for $name<T, S> {
            fn as_raw_fd(&self) -> std::os::fd::RawFd {
                self.get_ref().as_raw_fd()
            }
        }

        #[cfg(windows)]
        impl<T: Socket + std::os::windows::io::AsSocket, S: Shape> std::os::windows::io::AsSocket for $name<T, S> {
            fn as_socket(&self) -> std::os::windows::io::BorrowedSocket<'_> {
                self.get_ref().as_socket()
            }
        }

        #[cfg(windows)]
        impl<T: Socket + std::os::windows::io::AsRawSocket, S: Shape> std::os::windows::io::AsRawSocket for $name<T, S> {
            fn as_raw_socket(&self) -> std::os::windows::io::RawSocket {
                self.get_ref().as_raw_socket()
            }
        }

        $(
            $(#[$cfg])*
            impl<S: Shape> $name<$std, S> {
                /// Takes over a socket of the standard library, with its limits of time. It becomes non-blocking, also for whoever has a duplicate of it.
                ///
                /// # Errors
                ///
                /// The system's error.
                pub fn from_std(handle: &SnapHandle, socket: $std) -> io::Result<Self> {
                    let shared = Shared::new(Async::new(handle.reactor(), socket)?);
                    shared.adopt_limits()?;
                    Ok(Self::with(Arc::new(shared)))
                }

                /// The socket of the standard library, or this handle again if it is not the only one. It stays non-blocking.
                ///
                /// # Errors
                ///
                /// This handle, if there is another one.
                #[allow(clippy::result_large_err, reason = "it is the handle itself, not a description of what went wrong")]
                pub fn into_std(self) -> Result<$std, Self> {
                    Arc::try_unwrap(self.into_shared()).map(Shared::into_inner).map_err(Self::with)
                }

                /// Another file descriptor for the same socket, as in the standard library. They share limits and modes. For another handle [`Clone`] is
                /// enough, and costs no system call.
                ///
                /// # Errors
                ///
                /// The system's error.
                pub fn try_clone(&self) -> io::Result<Self> {
                    self.shared().duplicate(self.get_ref().try_clone()?).map(|shared| Self::with(Arc::new(shared)))
                }
            }

            $(#[$cfg])*
            impl $name<$std> {
                as_std! { $std:
                    local_addr() -> $addr;
                    take_error() -> Option<io::Error>;
                }
            }
        )*
    };
}

/// The limits of time, which all but the listeners have.
macro_rules! limited {
    ($name:ident: $($(#[$cfg:meta])* $std:ty, $addr:ty;)*) => {$(
        $(#[$cfg])*
        impl $name<$std> {
            /// How long a call that receives waits, `None` for as long as it takes: after that it ends with `WouldBlock`, and nothing that came is
            /// lost. It holds for what starts after this call.
            ///
            /// # Errors
            ///
            /// The system's error, `InvalidInput` for zero.
            pub fn set_read_timeout(&self, limit: Option<Duration>) -> io::Result<()> {
                self.get_ref().set_read_timeout(limit)?;
                // As the system rounded it.
                self.shared().set_limit(Direction::Read, self.get_ref().read_timeout()?)
            }

            /// As [`set_read_timeout`](Self::set_read_timeout), for a call that sends.
            ///
            /// # Errors
            ///
            /// As [`set_read_timeout`](Self::set_read_timeout).
            pub fn set_write_timeout(&self, limit: Option<Duration>) -> io::Result<()> {
                self.get_ref().set_write_timeout(limit)?;
                self.shared().set_limit(Direction::Write, self.get_ref().write_timeout()?)
            }

            as_std! { $std:
                read_timeout() -> Option<Duration>;
                write_timeout() -> Option<Duration>;
            }
        }

        $(#[$cfg])*
        impl $name<$std> {
            as_std! { $std: peer_addr() -> $addr; }
        }
    )*};
}

use {as_std, limited, socket};
