//! Opening sockets in ways std has no call for: with options that have to be set before a socket is bound or connected, and connecting without
//! blocking. The connects are async-io's. Without an option it is std that binds.

use std::io;
use std::net::{SocketAddr, TcpListener, TcpStream, UdpSocket};
#[cfg(unix)]
use std::os::unix::net::{SocketAddr as UnixSocketAddr, UnixDatagram, UnixListener, UnixStream};
use std::sync::Arc;

#[cfg(unix)]
use adaptif_gatotkaca_snap_contracts::error::SnapError;
use adaptif_gatotkaca_snap_contracts::socket::SocketOptions;

use crate::reactor::Reactor;
use crate::socket::Async;

#[cfg(unix)]
use unix as system;
#[cfg(windows)]
use windows as system;

/// How many connections may wait to be accepted, unless the caller says: std's number on most systems.
const TCP_BACKLOG: i32 = 128;
/// The same for a Unix listener, in std. A negative number is the most that the system allows.
#[cfg(unix)]
const UNIX_BACKLOG: i32 = if cfg!(target_os = "linux") { -1 } else { 128 };

fn backlog(asked: Option<u32>, default: i32) -> i32 {
    asked.map_or(default, |backlog| i32::try_from(backlog).unwrap_or(i32::MAX))
}

/// Listens on `addr`, and adds the listener to the reactor: [`listen_tcp`].
///
/// # Errors
///
/// The system's error, or `Unsupported` for an option it lacks.
pub fn bind_tcp(reactor: &Arc<Reactor>, addr: SocketAddr, options: &SocketOptions, backlog: Option<u32>) -> io::Result<Async<TcpListener>> {
    Async::new(reactor, listen_tcp(addr, options, backlog)?)
}

/// Listens on `addr`, as std's `bind` does: on unix with `SO_REUSEADDR`, which is set before the `options`, so that they have the last word.
/// `backlog` connections may wait to be accepted, or as many as in std.
///
/// # Errors
///
/// The system's error, or `Unsupported` for an option it lacks.
pub fn listen_tcp(addr: SocketAddr, options: &SocketOptions, backlog: Option<u32>) -> io::Result<TcpListener> {
    if options.is_empty() && backlog.is_none() {
        return TcpListener::bind(addr);
    }
    system::listen_tcp(addr, options, self::backlog(backlog, TCP_BACKLOG))
}

/// A UDP socket at `addr`. The `options` are set before it is bound.
///
/// # Errors
///
/// As [`listen_tcp`].
pub fn bind_udp(addr: SocketAddr, options: &SocketOptions) -> io::Result<UdpSocket> {
    if options.is_empty() { UdpSocket::bind(addr) } else { system::bind_udp(addr, options) }
}

/// Listens on `addr`. The `options` are set before it is bound. `backlog` connections may wait to be accepted, or as many as in std.
///
/// # Errors
///
/// As [`listen_tcp`].
#[cfg(unix)]
pub fn listen_unix(addr: &UnixSocketAddr, options: &SocketOptions, backlog: Option<u32>) -> io::Result<UnixListener> {
    if options.is_empty() && backlog.is_none() {
        return UnixListener::bind_addr(addr);
    }
    unix::listen_unix(addr, options, self::backlog(backlog, UNIX_BACKLOG))
}

/// A Unix socket for messages at `addr`. The `options` are set before it is bound.
///
/// # Errors
///
/// As [`listen_tcp`].
#[cfg(unix)]
pub fn bind_unix_datagram(addr: &UnixSocketAddr, options: &SocketOptions) -> io::Result<UnixDatagram> {
    if options.is_empty() { UnixDatagram::bind_addr(addr) } else { unix::bind_unix_datagram(addr, options) }
}

/// A non-blocking socket with `options`, to be connected to `addr` by [`Async::connect_opened`].
///
/// # Errors
///
/// As [`listen_tcp`].
pub fn open_tcp(addr: SocketAddr, options: &SocketOptions) -> io::Result<TcpStream> {
    system::open_tcp(addr, options)
}

impl Async<TcpStream> {
    /// Connects without blocking the thread: starts, waits until the socket is writable, and asks whether it worked.
    ///
    /// # Errors
    ///
    /// The system's error, `ConnectionRefused` for example.
    pub async fn connect(reactor: &Arc<Reactor>, addr: SocketAddr) -> io::Result<Self> {
        Self::connect_opened(reactor, open_tcp(addr, &SocketOptions::new())?, addr).await
    }

    /// As [`connect`](Self::connect), with a socket that the caller has opened, and perhaps bound or given options. It becomes non-blocking.
    ///
    /// # Errors
    ///
    /// The system's error.
    pub async fn connect_socket(reactor: &Arc<Reactor>, socket: TcpStream, addr: SocketAddr) -> io::Result<Self> {
        socket.set_nonblocking(true)?;
        Self::connect_opened(reactor, socket, addr).await
    }

    /// As [`connect_socket`](Self::connect_socket), for a socket that is non-blocking already: from [`open_tcp`].
    ///
    /// # Errors
    ///
    /// The system's error.
    pub async fn connect_opened(reactor: &Arc<Reactor>, socket: TcpStream, addr: SocketAddr) -> io::Result<Self> {
        system::start_tcp(&socket, addr)?;
        // To this machine it is connected by now, although the call says that it goes on: only then it has a peer. That saves a round of polling.
        // Elsewhere than on unix this is not known to hold.
        if cfg!(unix) && socket.peer_addr().is_ok() {
            return Self::from_nonblocking(reactor, socket);
        }
        let stream = Self::from_nonblocking(reactor, socket)?;
        stream.writable().await?;
        match stream.get_ref().take_error()? {
            None => Ok(stream),
            Some(error) => Err(error),
        }
    }
}

/// A non-blocking socket with `options`, to be connected by [`start_unix`].
///
/// # Errors
///
/// As [`listen_tcp`].
#[cfg(unix)]
pub fn open_unix(options: &SocketOptions) -> io::Result<UnixStream> {
    unix::open_unix(options)
}

/// Connects a socket from [`open_unix`]. A Unix socket is connected at once or not at all.
///
/// # Errors
///
/// The system's error: `WouldBlock` on Linux if as many connections wait at the listener as it takes. Nothing tells when it has room again. The
/// socket can be tried again then.
#[cfg(unix)]
pub fn start_unix(socket: &UnixStream, addr: &UnixSocketAddr) -> io::Result<()> {
    unix::connect(socket, &addr.try_into()?)
}

#[cfg(unix)]
impl Async<UnixStream> {
    /// Connects without blocking the thread.
    ///
    /// # Errors
    ///
    /// The system's error. On Linux, `NotConnected` if the listener's queue is full.
    pub async fn connect(reactor: &Arc<Reactor>, addr: &UnixSocketAddr) -> io::Result<Self> {
        if addr.is_unnamed() {
            return Err(SnapError::InvalidArgument.into());
        }
        let socket = open_unix(&SocketOptions::new())?;
        unix::start(&socket, &addr.try_into()?)?;
        let stream = Self::from_nonblocking(reactor, socket)?;
        stream.writable().await?;
        // On Linux the socket may become writable although connecting failed: only then it has no peer.
        stream.get_ref().peer_addr()?;
        Ok(stream)
    }
}

#[cfg(unix)]
mod unix {
    use std::ffi::c_int;
    use std::io;
    use std::mem;
    use std::net::{SocketAddr, TcpListener, TcpStream, UdpSocket};
    use std::os::fd::{AsRawFd, FromRawFd, OwnedFd};
    use std::os::unix::ffi::OsStrExt;
    use std::os::unix::net::{SocketAddr as UnixSocketAddr, UnixDatagram, UnixListener, UnixStream};

    use adaptif_gatotkaca_snap_contracts::error::SnapError;
    use adaptif_gatotkaca_snap_contracts::socket::SocketOptions;

    use crate::options::ApplyOptions;

    /// The error of a call that gives -1 for one.
    fn check(result: c_int) -> io::Result<c_int> {
        if result == -1 { Err(io::Error::last_os_error()) } else { Ok(result) }
    }

    /// An address as the system takes it.
    pub(super) enum Address {
        V4(libc::sockaddr_in),
        V6(libc::sockaddr_in6),
        /// With its length: that of an abstract name ends with the name.
        Unix(libc::sockaddr_un, usize),
    }

    impl Address {
        pub(super) fn family(&self) -> c_int {
            match self {
                Self::V4(_) => libc::AF_INET,
                Self::V6(_) => libc::AF_INET6,
                Self::Unix(..) => libc::AF_UNIX,
            }
        }

        /// The pointer lives as long as the borrow.
        fn as_raw(&self) -> (*const libc::sockaddr, libc::socklen_t) {
            let (addr, len) = match self {
                Self::V4(addr) => ((&raw const *addr).cast(), mem::size_of_val(addr)),
                Self::V6(addr) => ((&raw const *addr).cast(), mem::size_of_val(addr)),
                Self::Unix(addr, len) => ((&raw const *addr).cast(), *len),
            };
            // At most the size of a `sockaddr_un`.
            (addr, len as libc::socklen_t)
        }
    }

    impl From<SocketAddr> for Address {
        fn from(addr: SocketAddr) -> Self {
            match addr {
                SocketAddr::V4(addr) => {
                    // SAFETY: all zeros is a valid `sockaddr_in`.
                    let mut raw: libc::sockaddr_in = unsafe { mem::zeroed() };
                    raw.sin_family = libc::AF_INET as libc::sa_family_t;
                    raw.sin_port = addr.port().to_be();
                    raw.sin_addr.s_addr = u32::from_ne_bytes(addr.ip().octets());
                    Self::V4(raw)
                }
                SocketAddr::V6(addr) => {
                    // SAFETY: all zeros is a valid `sockaddr_in6`.
                    let mut raw: libc::sockaddr_in6 = unsafe { mem::zeroed() };
                    raw.sin6_family = libc::AF_INET6 as libc::sa_family_t;
                    raw.sin6_port = addr.port().to_be();
                    raw.sin6_flowinfo = addr.flowinfo();
                    raw.sin6_addr.s6_addr = addr.ip().octets();
                    raw.sin6_scope_id = addr.scope_id();
                    Self::V6(raw)
                }
            }
        }
    }

    impl TryFrom<&UnixSocketAddr> for Address {
        type Error = io::Error;

        fn try_from(addr: &UnixSocketAddr) -> io::Result<Self> {
            if let Some(path) = addr.as_pathname() {
                // The byte of zero that ends it is left out where the path fills all the room.
                return Self::unix(path.as_os_str().as_bytes(), 0, 1);
            }
            #[cfg(target_os = "android")]
            use std::os::android::net::SocketAddrExt;
            #[cfg(target_os = "linux")]
            use std::os::linux::net::SocketAddrExt;
            #[cfg(any(target_os = "linux", target_os = "android"))]
            if let Some(name) = addr.as_abstract_name() {
                return Self::unix(name, 1, 0);
            }
            // Without a name it has only a family. Linux binds a socket to a name of its own choice then.
            Self::unix(&[], 0, 0)
        }
    }

    impl Address {
        /// `name`, with so many zeros before and after it.
        fn unix(name: &[u8], before: usize, after: usize) -> io::Result<Self> {
            // SAFETY: all zeros is a valid `sockaddr_un`.
            let mut raw: libc::sockaddr_un = unsafe { mem::zeroed() };
            raw.sun_family = libc::AF_UNIX as libc::sa_family_t;
            let room = raw.sun_path.len();
            let Some(place) = raw.sun_path.get_mut(before..before + name.len()) else {
                return Err(SnapError::NameTooLong.into());
            };
            for (to, from) in place.iter_mut().zip(name) {
                *to = *from as _;
            }
            let len = mem::offset_of!(libc::sockaddr_un, sun_path) + room.min(before + name.len() + after);
            Ok(Self::Unix(raw, len))
        }
    }

    /// A socket with `options` that a child process does not inherit.
    fn new_socket(family: c_int, kind: c_int, blocking: bool, options: &SocketOptions) -> io::Result<OwnedFd> {
        // In one call where there are flags for both.
        const AT_ONCE: bool = cfg!(any(target_os = "linux", target_os = "android", target_os = "freebsd"));
        #[cfg(not(any(target_os = "aix", target_vendor = "apple", target_os = "espidf", target_os = "haiku")))]
        let kind = kind | libc::SOCK_CLOEXEC;
        #[cfg(any(target_os = "linux", target_os = "android", target_os = "freebsd"))]
        let kind = if blocking { kind } else { kind | libc::SOCK_NONBLOCK };
        // SAFETY: plain values.
        let raw = check(unsafe { libc::socket(family, kind, 0) })?;
        // SAFETY: a new socket that nobody else has.
        let socket = unsafe { OwnedFd::from_raw_fd(raw) };
        // These have no such flag: set it right after.
        #[cfg(any(target_os = "aix", target_vendor = "apple", target_os = "espidf", target_os = "haiku"))]
        // SAFETY: an open socket, and a plain value.
        check(unsafe { libc::fcntl(raw, libc::F_SETFD, libc::FD_CLOEXEC) })?;
        // Writing to a closed connection is an error of the call, not a signal.
        #[cfg(any(target_vendor = "apple", target_os = "freebsd", target_os = "netbsd", target_os = "dragonfly"))]
        SocketOptions::new().other(libc::SOL_SOCKET, libc::SO_NOSIGPIPE, 1).apply(&socket)?;
        if !blocking && !AT_ONCE {
            // Any socket will do for this call.
            let socket = UdpSocket::from(socket);
            socket.set_nonblocking(true)?;
            options.apply(&socket)?;
            return Ok(socket.into());
        }
        options.apply(&socket)?;
        Ok(socket)
    }

    fn bind(socket: &OwnedFd, addr: &Address) -> io::Result<()> {
        let (raw, len) = addr.as_raw();
        // SAFETY: an open socket, and a live address with its own size.
        check(unsafe { libc::bind(socket.as_raw_fd(), raw, len) }).map(drop)
    }

    fn listen(socket: &OwnedFd, backlog: c_int) -> io::Result<()> {
        // SAFETY: an open socket, and a plain value.
        check(unsafe { libc::listen(socket.as_raw_fd(), backlog) }).map(drop)
    }

    pub(super) fn listen_tcp(addr: SocketAddr, options: &SocketOptions, backlog: c_int) -> io::Result<TcpListener> {
        let addr = Address::from(addr);
        // As std's `bind` does.
        let socket = new_socket(addr.family(), libc::SOCK_STREAM, true, &SocketOptions::new().reuse_address(true))?;
        options.apply(&socket)?;
        bind(&socket, &addr)?;
        listen(&socket, backlog)?;
        Ok(socket.into())
    }

    pub(super) fn bind_udp(addr: SocketAddr, options: &SocketOptions) -> io::Result<UdpSocket> {
        let addr = Address::from(addr);
        let socket = new_socket(addr.family(), libc::SOCK_DGRAM, true, options)?;
        bind(&socket, &addr)?;
        Ok(socket.into())
    }

    pub(super) fn listen_unix(addr: &UnixSocketAddr, options: &SocketOptions, backlog: c_int) -> io::Result<UnixListener> {
        let socket = new_socket(libc::AF_UNIX, libc::SOCK_STREAM, true, options)?;
        bind(&socket, &addr.try_into()?)?;
        listen(&socket, backlog)?;
        Ok(socket.into())
    }

    pub(super) fn bind_unix_datagram(addr: &UnixSocketAddr, options: &SocketOptions) -> io::Result<UnixDatagram> {
        let socket = new_socket(libc::AF_UNIX, libc::SOCK_DGRAM, true, options)?;
        bind(&socket, &addr.try_into()?)?;
        Ok(socket.into())
    }

    pub(super) fn open_tcp(addr: SocketAddr, options: &SocketOptions) -> io::Result<TcpStream> {
        let family = if addr.is_ipv4() { libc::AF_INET } else { libc::AF_INET6 };
        Ok(new_socket(family, libc::SOCK_STREAM, false, options)?.into())
    }

    pub(super) fn open_unix(options: &SocketOptions) -> io::Result<UnixStream> {
        Ok(new_socket(libc::AF_UNIX, libc::SOCK_STREAM, false, options)?.into())
    }

    pub(super) fn connect(socket: &impl AsRawFd, addr: &Address) -> io::Result<()> {
        let (raw, len) = addr.as_raw();
        // SAFETY: an open socket, and a live address with its own size.
        check(unsafe { libc::connect(socket.as_raw_fd(), raw, len) }).map(drop)
    }

    /// Starts connecting. `Ok` means that it goes on, or is done already.
    pub(super) fn start(socket: &impl AsRawFd, addr: &Address) -> io::Result<()> {
        match connect(socket, addr) {
            // `WouldBlock` is `EAGAIN`, and `EWOULDBLOCK` where that is another number.
            Err(error) if error.raw_os_error() != Some(libc::EINPROGRESS) && error.kind() != io::ErrorKind::WouldBlock => Err(error),
            _ => Ok(()),
        }
    }

    pub(super) fn start_tcp(socket: &TcpStream, addr: SocketAddr) -> io::Result<()> {
        start(socket, &addr.into())
    }
}

#[cfg(windows)]
mod windows {
    use std::io;
    use std::mem;
    use std::net::{SocketAddr, TcpListener, TcpStream, UdpSocket};
    use std::os::windows::io::{AsRawSocket, FromRawSocket, OwnedSocket, RawSocket};
    use std::sync::Once;

    use adaptif_gatotkaca_snap_contracts::socket::SocketOptions;
    use windows_sys::Win32::Networking::WinSock::{
        self, AF_INET, AF_INET6, INVALID_SOCKET, IPPROTO_TCP, IPPROTO_UDP, SOCK_DGRAM, SOCK_STREAM, SOCKADDR, SOCKADDR_IN, SOCKADDR_IN6,
        WSA_FLAG_NO_HANDLE_INHERIT, WSA_FLAG_OVERLAPPED, WSADATA, WSAEWOULDBLOCK, WSAGetLastError, WSASocketW, WSAStartup,
    };

    use crate::options::ApplyOptions;

    fn last_error() -> io::Error {
        // SAFETY: only reads this thread's last error.
        io::Error::from_raw_os_error(unsafe { WSAGetLastError() })
    }

    /// The error of a call that does not give 0.
    fn check(result: i32) -> io::Result<()> {
        if result == 0 { Ok(()) } else { Err(last_error()) }
    }

    /// A blocking socket with `options` that is not inheritable, unlike smol's (`PARITY.md`, N11).
    fn new_socket(addr: SocketAddr, kind: i32, protocol: i32, options: &SocketOptions) -> io::Result<OwnedSocket> {
        static STARTED: Once = Once::new();
        STARTED.call_once(|| {
            // SAFETY: all zeros is a valid `WSADATA`, and the pointer is to a live local. An error shows in the next call.
            unsafe {
                let mut data: WSADATA = mem::zeroed();
                WSAStartup(0x202, &mut data);
            }
        });
        let family = if addr.is_ipv4() { AF_INET } else { AF_INET6 };
        // SAFETY: plain values, and a null pointer where the call takes none.
        let raw =
            unsafe { WSASocketW(i32::from(family), kind, protocol, std::ptr::null(), 0, WSA_FLAG_OVERLAPPED | WSA_FLAG_NO_HANDLE_INHERIT) };
        if raw == INVALID_SOCKET {
            return Err(last_error());
        }
        // SAFETY: a new socket that nobody else has.
        let socket = unsafe { OwnedSocket::from_raw_socket(raw as RawSocket) };
        options.apply(&socket)?;
        Ok(socket)
    }

    /// Calls `call` with `addr` as the system takes it, and its length.
    fn with_address(addr: SocketAddr, call: impl FnOnce(*const SOCKADDR, i32) -> i32) -> io::Result<()> {
        check(match addr {
            SocketAddr::V4(addr) => {
                // SAFETY: all zeros is a valid `SOCKADDR_IN`.
                let mut raw: SOCKADDR_IN = unsafe { mem::zeroed() };
                raw.sin_family = AF_INET;
                raw.sin_port = addr.port().to_be();
                raw.sin_addr.S_un.S_addr = u32::from_ne_bytes(addr.ip().octets());
                call((&raw const raw).cast(), mem::size_of::<SOCKADDR_IN>() as i32)
            }
            SocketAddr::V6(addr) => {
                // SAFETY: all zeros is a valid `SOCKADDR_IN6`.
                let mut raw: SOCKADDR_IN6 = unsafe { mem::zeroed() };
                raw.sin6_family = AF_INET6;
                raw.sin6_port = addr.port().to_be();
                raw.sin6_flowinfo = addr.flowinfo();
                raw.sin6_addr.u.Byte = addr.ip().octets();
                raw.Anonymous.sin6_scope_id = addr.scope_id();
                call((&raw const raw).cast(), mem::size_of::<SOCKADDR_IN6>() as i32)
            }
        })
    }

    fn bind(socket: &OwnedSocket, addr: SocketAddr) -> io::Result<()> {
        // SAFETY: an open socket, and a live address with its own size.
        with_address(addr, |raw, len| unsafe { WinSock::bind(socket.as_raw_socket() as _, raw, len) })
    }

    pub(super) fn listen_tcp(addr: SocketAddr, options: &SocketOptions, backlog: i32) -> io::Result<TcpListener> {
        let socket = new_socket(addr, SOCK_STREAM, IPPROTO_TCP, options)?;
        bind(&socket, addr)?;
        // SAFETY: an open socket, and a plain value.
        check(unsafe { WinSock::listen(socket.as_raw_socket() as _, backlog) })?;
        Ok(socket.into())
    }

    pub(super) fn bind_udp(addr: SocketAddr, options: &SocketOptions) -> io::Result<UdpSocket> {
        let socket = new_socket(addr, SOCK_DGRAM, IPPROTO_UDP, options)?;
        bind(&socket, addr)?;
        Ok(socket.into())
    }

    pub(super) fn open_tcp(addr: SocketAddr, options: &SocketOptions) -> io::Result<TcpStream> {
        let socket = TcpStream::from(new_socket(addr, SOCK_STREAM, IPPROTO_TCP, options)?);
        socket.set_nonblocking(true)?;
        Ok(socket)
    }

    /// Starts connecting. `Ok` means that it goes on, or is done already.
    pub(super) fn start_tcp(stream: &TcpStream, addr: SocketAddr) -> io::Result<()> {
        // SAFETY: an open socket, and a live address with its own size.
        match with_address(addr, |raw, len| unsafe { WinSock::connect(stream.as_raw_socket() as _, raw, len) }) {
            Err(error) if error.raw_os_error() != Some(WSAEWOULDBLOCK) => Err(error),
            _ => Ok(()),
        }
    }
}
