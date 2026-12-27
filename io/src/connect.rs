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
    use rustix::net::{AddressFamily, SocketType, bind, listen, sockopt};
    let family = if addr.is_ipv4() { AddressFamily::INET } else { AddressFamily::INET6 };
    let socket = unix::new_socket(family, SocketType::STREAM, None)?;
    // As std's `bind` does.
    sockopt::set_socket_reuseaddr(&socket, true)?;
    if config.reuse_port {
        #[cfg(any(target_os = "solaris", target_os = "illumos"))]
        return Err(io::ErrorKind::Unsupported.into());
        #[cfg(not(any(target_os = "solaris", target_os = "illumos")))]
        sockopt::set_socket_reuseport(&socket, true)?;
    }
    bind(&socket, &addr)?;
    // 128 is std's number on most systems.
    listen(&socket, config.backlog.map_or(128, |backlog| i32::try_from(backlog).unwrap_or(i32::MAX)))?;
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
    use std::io;
    use std::net::{SocketAddr, TcpStream};
    use std::os::fd::{AsFd, OwnedFd};
    use std::os::unix::net::{SocketAddr as UnixSocketAddr, UnixStream};

    use rustix::io::Errno;
    use rustix::net::addr::SocketAddrArg;
    use rustix::net::{AddressFamily, Protocol, SocketAddrUnix, SocketFlags, SocketType, connect, ipproto, socket_with, sockopt};

    use super::TcpOption;

    /// A blocking socket that a child process does not inherit.
    pub(super) fn new_socket(family: AddressFamily, kind: SocketType, protocol: Option<Protocol>) -> io::Result<OwnedFd> {
        #[cfg(not(any(target_os = "aix", target_vendor = "apple", target_os = "espidf", target_os = "haiku")))]
        let socket = socket_with(family, kind, SocketFlags::CLOEXEC, protocol)?;
        // These have no such flag: set it right after.
        #[cfg(any(target_os = "aix", target_vendor = "apple", target_os = "espidf", target_os = "haiku"))]
        let socket = {
            let socket = socket_with(family, kind, SocketFlags::empty(), protocol)?;
            rustix::io::fcntl_setfd(&socket, rustix::io::fcntl_getfd(&socket)? | rustix::io::FdFlags::CLOEXEC)?;
            socket
        };
        // Writing to a closed connection is an error of the call, not a signal.
        #[cfg(any(target_vendor = "apple", target_os = "freebsd", target_os = "netbsd", target_os = "dragonfly"))]
        rustix::net::sockopt::set_socket_nosigpipe(&socket, true)?;
        Ok(socket)
    }

    /// Starts connecting. `Ok` means that it goes on, or is done already.
    fn start(socket: impl AsFd, addr: &impl SocketAddrArg) -> io::Result<()> {
        match connect(socket, addr) {
            Ok(()) | Err(Errno::INPROGRESS | Errno::AGAIN) => Ok(()),
            // The same number as `AGAIN` on most systems, and not on all.
            Err(error) if error == Errno::WOULDBLOCK => Ok(()),
            Err(error) => Err(error.into()),
        }
    }

    pub(super) fn new_tcp(addr: SocketAddr) -> io::Result<TcpStream> {
        let family = if addr.is_ipv4() { AddressFamily::INET } else { AddressFamily::INET6 };
        Ok(new_socket(family, SocketType::STREAM, Some(ipproto::TCP))?.into())
    }

    pub(super) fn start_tcp(socket: &TcpStream, addr: SocketAddr) -> io::Result<()> {
        start(socket, &addr)
    }

    pub(super) fn set_option(socket: &TcpStream, option: TcpOption) -> io::Result<()> {
        let size = |bytes| usize::try_from(bytes).unwrap_or(usize::MAX);
        match option {
            TcpOption::ReuseAddress(on) => sockopt::set_socket_reuseaddr(socket, on)?,
            TcpOption::SendBuffer(bytes) => sockopt::set_socket_send_buffer_size(socket, size(bytes))?,
            TcpOption::ReceiveBuffer(bytes) => sockopt::set_socket_recv_buffer_size(socket, size(bytes))?,
        }
        Ok(())
    }

    pub(super) fn start_unix(addr: &UnixSocketAddr) -> io::Result<UnixStream> {
        let addr = to_rustix(addr)?;
        let socket = new_socket(AddressFamily::UNIX, SocketType::STREAM, None)?;
        rustix::io::ioctl_fionbio(&socket, true)?;
        start(&socket, &addr)?;
        Ok(socket.into())
    }

    fn to_rustix(addr: &UnixSocketAddr) -> io::Result<SocketAddrUnix> {
        if let Some(path) = addr.as_pathname() {
            return Ok(SocketAddrUnix::new(path)?);
        }
        #[cfg(target_os = "android")]
        use std::os::android::net::SocketAddrExt;
        #[cfg(target_os = "linux")]
        use std::os::linux::net::SocketAddrExt;
        #[cfg(any(target_os = "linux", target_os = "android"))]
        if let Some(name) = addr.as_abstract_name() {
            return Ok(SocketAddrUnix::new_abstract_name(name)?);
        }
        Err(io::Error::new(io::ErrorKind::InvalidInput, "cannot connect to an unnamed address"))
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
