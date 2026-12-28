//! Opening sockets in ways std has no call for: connecting without blocking, and listening with options. The connects are async-io's.

use std::io;
use std::net::{SocketAddr, TcpListener, TcpStream};
#[cfg(unix)]
use std::os::unix::net::{SocketAddr as UnixSocketAddr, UnixStream};
use std::sync::Arc;

use crate::reactor::Reactor;
use crate::socket::Async;

/// What a listener asks for beyond std's defaults.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct ListenConfig {
    /// `SO_REUSEPORT`: several sockets on one port. Unix only.
    pub reuse_port: bool,
    /// The length of the queue of connections not accepted yet. Outside unix it stays std's.
    pub backlog: Option<u32>,
}

/// Listens on `addr`. Without options this is std's own `bind`.
///
/// # Errors
///
/// The system's error, or `Unsupported` for an option it lacks.
pub fn bind_tcp(reactor: &Arc<Reactor>, addr: SocketAddr, config: ListenConfig) -> io::Result<Async<TcpListener>> {
    let listener = if config == ListenConfig::default() { TcpListener::bind(addr)? } else { listen(addr, config)? };
    Async::new(reactor, listener)
}

#[cfg(unix)]
fn listen(addr: SocketAddr, config: ListenConfig) -> io::Result<TcpListener> {
    let addr = unix::Address::from(addr);
    let socket = unix::new_socket(addr.family())?;
    // As std's `bind` does.
    unix::set(&socket, libc::SO_REUSEADDR, 1)?;
    if config.reuse_port {
        #[cfg(any(target_os = "solaris", target_os = "illumos"))]
        return Err(io::ErrorKind::Unsupported.into());
        #[cfg(not(any(target_os = "solaris", target_os = "illumos")))]
        unix::set(&socket, libc::SO_REUSEPORT, 1)?;
    }
    // 128 is std's number on most systems.
    unix::bind_and_listen(&socket, &addr, config.backlog.map_or(128, |backlog| i32::try_from(backlog).unwrap_or(i32::MAX)))?;
    Ok(socket.into())
}

#[cfg(not(unix))]
fn listen(addr: SocketAddr, config: ListenConfig) -> io::Result<TcpListener> {
    if config.reuse_port {
        return Err(io::Error::new(io::ErrorKind::Unsupported, "SO_REUSEPORT is unix only"));
    }
    TcpListener::bind(addr)
}

#[cfg(any(unix, windows))]
impl Async<TcpStream> {
    /// Connects without blocking the thread: starts, waits until the socket is writable, and asks whether it worked.
    ///
    /// # Errors
    ///
    /// The system's error, `ConnectionRefused` for example.
    pub async fn connect(reactor: &Arc<Reactor>, addr: SocketAddr) -> io::Result<Self> {
        Self::connect_socket(reactor, system::new_tcp(addr)?, addr).await
    }

    /// As [`connect`](Self::connect), with a socket that the caller has opened, and perhaps bound or given options. It becomes non-blocking.
    ///
    /// # Errors
    ///
    /// The system's error.
    pub async fn connect_socket(reactor: &Arc<Reactor>, socket: TcpStream, addr: SocketAddr) -> io::Result<Self> {
        socket.set_nonblocking(true)?;
        system::start_tcp(&socket, addr)?;
        let stream = Self::new_nonblocking(reactor, socket)?;
        stream.writable().await?;
        match stream.get_ref().take_error()? {
            None => Ok(stream),
            Some(error) => Err(error),
        }
    }
}

/// An option of a TCP socket that std cannot set.
#[cfg(any(unix, windows))]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TcpOption {
    /// `SO_REUSEADDR`.
    ReuseAddress(bool),
    /// `SO_SNDBUF`, in bytes.
    SendBuffer(u32),
    /// `SO_RCVBUF`, in bytes.
    ReceiveBuffer(u32),
}

/// Sets `option`.
///
/// # Errors
///
/// The system's error.
#[cfg(any(unix, windows))]
pub fn set_tcp_option(socket: &TcpStream, option: TcpOption) -> io::Result<()> {
    system::set_option(socket, option)
}

#[cfg(unix)]
use unix as system;
#[cfg(windows)]
use windows as system;

#[cfg(unix)]
impl Async<UnixStream> {
    /// Connects without blocking the thread.
    ///
    /// # Errors
    ///
    /// The system's error. On Linux, `NotConnected` if the listener's queue is full.
    pub async fn connect(reactor: &Arc<Reactor>, addr: &UnixSocketAddr) -> io::Result<Self> {
        let stream = Self::new_nonblocking(reactor, unix::start_unix(addr)?)?;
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
    use std::net::{SocketAddr, TcpStream};
    use std::os::fd::{AsRawFd, FromRawFd, OwnedFd};
    use std::os::unix::ffi::OsStrExt;
    use std::os::unix::net::{SocketAddr as UnixSocketAddr, UnixStream};

    use super::TcpOption;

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
            Err(io::Error::new(io::ErrorKind::InvalidInput, "cannot connect to an unnamed address"))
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
                return Err(io::Error::from_raw_os_error(libc::ENAMETOOLONG));
            };
            for (to, from) in place.iter_mut().zip(name) {
                *to = *from as _;
            }
            let len = mem::offset_of!(libc::sockaddr_un, sun_path) + room.min(before + name.len() + after);
            Ok(Self::Unix(raw, len))
        }
    }

    /// A blocking stream socket that a child process does not inherit.
    pub(super) fn new_socket(family: c_int) -> io::Result<OwnedFd> {
        #[cfg(not(any(target_os = "aix", target_vendor = "apple", target_os = "espidf", target_os = "haiku")))]
        let kind = libc::SOCK_STREAM | libc::SOCK_CLOEXEC;
        #[cfg(any(target_os = "aix", target_vendor = "apple", target_os = "espidf", target_os = "haiku"))]
        let kind = libc::SOCK_STREAM;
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
        set(&socket, libc::SO_NOSIGPIPE, 1)?;
        Ok(socket)
    }

    /// Sets an option of `SOL_SOCKET`.
    pub(super) fn set(socket: &impl AsRawFd, name: c_int, value: c_int) -> io::Result<()> {
        let len = mem::size_of::<c_int>() as libc::socklen_t;
        // SAFETY: an open socket, and a live integer with its own size.
        check(unsafe { libc::setsockopt(socket.as_raw_fd(), libc::SOL_SOCKET, name, (&raw const value).cast(), len) })?;
        Ok(())
    }

    pub(super) fn bind_and_listen(socket: &OwnedFd, addr: &Address, backlog: c_int) -> io::Result<()> {
        let (raw, len) = addr.as_raw();
        // SAFETY: an open socket, and a live address with its own size.
        check(unsafe { libc::bind(socket.as_raw_fd(), raw, len) })?;
        // SAFETY: an open socket, and a plain value.
        check(unsafe { libc::listen(socket.as_raw_fd(), backlog) })?;
        Ok(())
    }

    /// Starts connecting. `Ok` means that it goes on, or is done already.
    fn start(socket: &impl AsRawFd, addr: &Address) -> io::Result<()> {
        let (raw, len) = addr.as_raw();
        // SAFETY: an open socket, and a live address with its own size.
        match check(unsafe { libc::connect(socket.as_raw_fd(), raw, len) }) {
            // `WouldBlock` is `EAGAIN`, and `EWOULDBLOCK` where that is another number.
            Err(error) if error.raw_os_error() != Some(libc::EINPROGRESS) && error.kind() != io::ErrorKind::WouldBlock => Err(error),
            _ => Ok(()),
        }
    }

    pub(super) fn new_tcp(addr: SocketAddr) -> io::Result<TcpStream> {
        Ok(new_socket(Address::from(addr).family())?.into())
    }

    pub(super) fn start_tcp(socket: &TcpStream, addr: SocketAddr) -> io::Result<()> {
        start(socket, &addr.into())
    }

    pub(super) fn set_option(socket: &TcpStream, option: TcpOption) -> io::Result<()> {
        let size = |bytes| c_int::try_from(bytes).map_err(|_| io::Error::from_raw_os_error(libc::EINVAL));
        match option {
            TcpOption::ReuseAddress(on) => set(socket, libc::SO_REUSEADDR, c_int::from(on)),
            TcpOption::SendBuffer(bytes) => set(socket, libc::SO_SNDBUF, size(bytes)?),
            TcpOption::ReceiveBuffer(bytes) => set(socket, libc::SO_RCVBUF, size(bytes)?),
        }
    }

    pub(super) fn start_unix(addr: &UnixSocketAddr) -> io::Result<UnixStream> {
        let addr = Address::try_from(addr)?;
        let socket = UnixStream::from(new_socket(addr.family())?);
        socket.set_nonblocking(true)?;
        start(&socket, &addr)?;
        Ok(socket)
    }
}

#[cfg(windows)]
mod windows {
    use std::io;
    use std::mem;
    use std::net::{SocketAddr, TcpStream};
    use std::os::windows::io::{AsRawSocket, FromRawSocket, OwnedSocket, RawSocket};
    use std::sync::Once;

    use windows_sys::Win32::Networking::WinSock::{
        AF_INET, AF_INET6, INVALID_SOCKET, IPPROTO_TCP, SO_RCVBUF, SO_REUSEADDR, SO_SNDBUF, SOCK_STREAM, SOCKADDR, SOCKADDR_IN,
        SOCKADDR_IN6, SOL_SOCKET, WSA_FLAG_NO_HANDLE_INHERIT, WSA_FLAG_OVERLAPPED, WSADATA, WSAEWOULDBLOCK, WSAGetLastError, WSASocketW,
        WSAStartup, connect, setsockopt,
    };

    use super::TcpOption;

    fn last_error() -> io::Error {
        // SAFETY: only reads this thread's last error.
        io::Error::from_raw_os_error(unsafe { WSAGetLastError() })
    }

    /// A socket that is not inheritable, unlike smol's (`PARITY.md`, N11).
    pub(super) fn new_tcp(addr: SocketAddr) -> io::Result<TcpStream> {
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
        let raw = unsafe {
            WSASocketW(i32::from(family), SOCK_STREAM, IPPROTO_TCP, std::ptr::null(), 0, WSA_FLAG_OVERLAPPED | WSA_FLAG_NO_HANDLE_INHERIT)
        };
        if raw == INVALID_SOCKET {
            return Err(last_error());
        }
        // SAFETY: a new socket that nobody else has.
        Ok(TcpStream::from(unsafe { OwnedSocket::from_raw_socket(raw as RawSocket) }))
    }

    pub(super) fn set_option(socket: &TcpStream, option: TcpOption) -> io::Result<()> {
        let size = |bytes| i32::try_from(bytes).unwrap_or(i32::MAX);
        let (name, value) = match option {
            TcpOption::ReuseAddress(on) => (SO_REUSEADDR, i32::from(on)),
            TcpOption::SendBuffer(bytes) => (SO_SNDBUF, size(bytes)),
            TcpOption::ReceiveBuffer(bytes) => (SO_RCVBUF, size(bytes)),
        };
        // SAFETY: an open socket, and a live integer with its own size.
        let result =
            unsafe { setsockopt(socket.as_raw_socket() as _, SOL_SOCKET, name, (&raw const value).cast(), mem::size_of::<i32>() as i32) };
        if result == 0 { Ok(()) } else { Err(last_error()) }
    }

    /// Starts connecting. `Ok` means that it goes on, or is done already.
    pub(super) fn start_tcp(stream: &TcpStream, addr: SocketAddr) -> io::Result<()> {
        let socket = stream.as_raw_socket() as usize;
        let result = match addr {
            SocketAddr::V4(addr) => {
                // SAFETY: all zeros is a valid `SOCKADDR_IN`.
                let mut raw: SOCKADDR_IN = unsafe { mem::zeroed() };
                raw.sin_family = AF_INET;
                raw.sin_port = addr.port().to_be();
                raw.sin_addr.S_un.S_addr = u32::from_ne_bytes(addr.ip().octets());
                // SAFETY: an open socket, and a live address with its own size.
                unsafe { connect(socket as _, (&raw const raw).cast::<SOCKADDR>(), mem::size_of::<SOCKADDR_IN>() as i32) }
            }
            SocketAddr::V6(addr) => {
                // SAFETY: all zeros is a valid `SOCKADDR_IN6`.
                let mut raw: SOCKADDR_IN6 = unsafe { mem::zeroed() };
                raw.sin6_family = AF_INET6;
                raw.sin6_port = addr.port().to_be();
                raw.sin6_flowinfo = addr.flowinfo();
                raw.sin6_addr.u.Byte = addr.ip().octets();
                raw.Anonymous.sin6_scope_id = addr.scope_id();
                // SAFETY: as above.
                unsafe { connect(socket as _, (&raw const raw).cast::<SOCKADDR>(), mem::size_of::<SOCKADDR_IN6>() as i32) }
            }
        };
        if result != 0 {
            let error = last_error();
            if error.raw_os_error() != Some(WSAEWOULDBLOCK) {
                return Err(error);
            }
        }
        Ok(())
    }
}
