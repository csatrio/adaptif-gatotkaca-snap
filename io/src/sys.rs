//! What differs between unix and Windows.

#[cfg(unix)]
mod imp {
    use std::io;
    use std::os::fd::{AsRawFd, RawFd};

    use mio::event::Source;
    use mio::unix::SourceFd;
    use mio::{Interest, Registry, Token};

    pub(crate) fn raw(socket: &impl AsRawFd) -> RawFd {
        socket.as_raw_fd()
    }

    /// A descriptor for mio to watch. Dropping it does not close the descriptor.
    #[derive(Debug)]
    pub(crate) struct Watched(RawFd);

    impl Watched {
        /// # Safety
        /// `raw` is open for as long as this lives.
        pub(crate) unsafe fn new(raw: RawFd) -> Self {
            Self(raw)
        }
    }

    impl Source for Watched {
        fn register(&mut self, registry: &Registry, token: Token, interests: Interest) -> io::Result<()> {
            SourceFd(&self.0).register(registry, token, interests)
        }

        fn reregister(&mut self, registry: &Registry, token: Token, interests: Interest) -> io::Result<()> {
            SourceFd(&self.0).reregister(registry, token, interests)
        }

        fn deregister(&mut self, registry: &Registry) -> io::Result<()> {
            SourceFd(&self.0).deregister(registry)
        }
    }
}

#[cfg(windows)]
mod imp {
    use std::io;
    use std::os::windows::io::{AsRawSocket, FromRawSocket, IntoRawSocket, RawSocket};

    use mio::event::Source;
    use mio::net::UdpSocket;
    use mio::{Interest, Registry, Token};

    pub(crate) fn raw(socket: &impl AsRawSocket) -> RawSocket {
        socket.as_raw_socket()
    }

    /// A socket for mio to watch. Dropping it does not close the socket.
    ///
    /// mio has no call for a raw socket on Windows, and only watches its own types. All of them hand the raw socket to the same code, so one
    /// type does for every kind of socket. No call of `UdpSocket` is ever made on it. `None` only while it is dropped.
    #[derive(Debug)]
    pub(crate) struct Watched(Option<UdpSocket>);

    impl Watched {
        /// # Safety
        /// `raw` is open for as long as this lives.
        pub(crate) unsafe fn new(raw: RawSocket) -> Self {
            // SAFETY: open, by the caller's contract. It is not ours to close: `drop` gives it back.
            Self(Some(unsafe { UdpSocket::from_raw_socket(raw) }))
        }

        fn socket(&mut self) -> io::Result<&mut UdpSocket> {
            self.0.as_mut().ok_or_else(|| io::ErrorKind::NotFound.into())
        }
    }

    impl Drop for Watched {
        fn drop(&mut self) {
            // Frees what mio keeps of it, and leaves the socket open.
            let _ = self.0.take().map(IntoRawSocket::into_raw_socket);
        }
    }

    impl Source for Watched {
        fn register(&mut self, registry: &Registry, token: Token, interests: Interest) -> io::Result<()> {
            self.socket()?.register(registry, token, interests)
        }

        fn reregister(&mut self, registry: &Registry, token: Token, interests: Interest) -> io::Result<()> {
            self.socket()?.reregister(registry, token, interests)
        }

        fn deregister(&mut self, registry: &Registry) -> io::Result<()> {
            self.socket()?.deregister(registry)
        }
    }
}

pub(crate) use imp::{Watched, raw};

/// Who was at the other end when the stream was connected, as the kernel saw it.
///
/// # Errors
///
/// The system's error.
#[cfg(any(target_os = "linux", target_os = "android"))]
pub fn peer_credentials(stream: &std::os::unix::net::UnixStream) -> std::io::Result<adaptif_gatotkaca_runtime::net::UnixCredentials> {
    use std::os::fd::AsRawFd;
    let mut peer = libc::ucred { pid: 0, uid: 0, gid: 0 };
    let mut len = size_of::<libc::ucred>() as libc::socklen_t;
    // SAFETY: an open socket, a pointer to a live `ucred`, and its size.
    let result = unsafe { libc::getsockopt(stream.as_raw_fd(), libc::SOL_SOCKET, libc::SO_PEERCRED, (&raw mut peer).cast(), &raw mut len) };
    if result != 0 {
        return Err(std::io::Error::last_os_error());
    }
    // Zero stands for a process of another namespace.
    Ok(adaptif_gatotkaca_runtime::net::UnixCredentials::new(peer.uid, peer.gid, Some(peer.pid).filter(|pid| *pid != 0)))
}

/// Who was at the other end when the stream was connected, as the kernel saw it.
///
/// # Errors
///
/// The system's error, or `Unsupported` where there is no such call.
#[cfg(all(unix, not(any(target_os = "linux", target_os = "android"))))]
pub fn peer_credentials(stream: &std::os::unix::net::UnixStream) -> std::io::Result<adaptif_gatotkaca_runtime::net::UnixCredentials> {
    #[cfg(any(target_vendor = "apple", target_os = "freebsd", target_os = "dragonfly", target_os = "openbsd", target_os = "netbsd"))]
    {
        use std::os::fd::AsRawFd;
        unsafe extern "C" {
            // `uid_t` and `gid_t` are 32 bits on all of these.
            fn getpeereid(socket: std::ffi::c_int, uid: *mut u32, gid: *mut u32) -> std::ffi::c_int;
        }
        let (mut uid, mut gid) = (0, 0);
        // SAFETY: an open socket, and pointers to two live integers of the right size.
        if unsafe { getpeereid(stream.as_raw_fd(), &mut uid, &mut gid) } != 0 {
            return Err(std::io::Error::last_os_error());
        }
        Ok(adaptif_gatotkaca_runtime::net::UnixCredentials::new(uid, gid, peer_pid(stream)))
    }
    #[cfg(not(any(target_vendor = "apple", target_os = "freebsd", target_os = "dragonfly", target_os = "openbsd", target_os = "netbsd")))]
    {
        let _ = stream;
        Err(std::io::ErrorKind::Unsupported.into())
    }
}

#[cfg(target_vendor = "apple")]
fn peer_pid(stream: &std::os::unix::net::UnixStream) -> Option<i32> {
    use std::ffi::{c_int, c_void};
    use std::os::fd::AsRawFd;
    // From <sys/un.h>.
    const SOL_LOCAL: c_int = 0;
    const LOCAL_PEERPID: c_int = 2;
    unsafe extern "C" {
        fn getsockopt(socket: c_int, level: c_int, name: c_int, value: *mut c_void, len: *mut u32) -> c_int;
    }
    let mut pid: c_int = 0;
    let mut len = size_of::<c_int>() as u32;
    // SAFETY: an open socket, a pointer to a live integer, and its size.
    let result = unsafe { getsockopt(stream.as_raw_fd(), SOL_LOCAL, LOCAL_PEERPID, (&raw mut pid).cast(), &mut len) };
    (result == 0).then_some(pid)
}

#[cfg(any(target_os = "freebsd", target_os = "dragonfly", target_os = "openbsd", target_os = "netbsd"))]
fn peer_pid(_: &std::os::unix::net::UnixStream) -> Option<i32> {
    None
}

/// Receives one datagram into `buf`. A datagram longer than `buf` is cut to it, as on unix, where Windows would give an error.
///
/// Does not wait on a non-blocking socket.
///
/// # Errors
///
/// The system's error, `WouldBlock` if there is no datagram.
#[cfg(windows)]
pub fn recv_cut(socket: &std::net::UdpSocket, buf: &mut [u8]) -> std::io::Result<usize> {
    use std::os::windows::io::AsRawSocket;
    use windows_sys::Win32::Networking::WinSock::recv;

    let len = i32::try_from(buf.len()).unwrap_or(i32::MAX);
    // SAFETY: a socket that the borrow keeps open, and the pointer to a live slice that is ours alone, of at least `len` bytes.
    let received = unsafe { recv(socket.as_raw_socket() as _, buf.as_mut_ptr(), len, 0) };
    received_or_cut(received, len)
}

/// As [`recv_cut`], with the sender.
///
/// # Errors
///
/// As [`recv_cut`], and `InvalidData` for a sender whose address is neither IPv4 nor IPv6.
#[cfg(windows)]
pub fn recv_from_cut(socket: &std::net::UdpSocket, buf: &mut [u8]) -> std::io::Result<(usize, std::net::SocketAddr)> {
    use std::mem;
    use std::net::{Ipv4Addr, Ipv6Addr, SocketAddrV4, SocketAddrV6};
    use std::os::windows::io::AsRawSocket;
    use windows_sys::Win32::Networking::WinSock::{AF_INET, AF_INET6, SOCKADDR, SOCKADDR_IN, SOCKADDR_IN6, SOCKADDR_STORAGE, recvfrom};

    let len = i32::try_from(buf.len()).unwrap_or(i32::MAX);
    // SAFETY: all zeros is a valid `SOCKADDR_STORAGE`.
    let mut from: SOCKADDR_STORAGE = unsafe { mem::zeroed() };
    let mut from_len = mem::size_of::<SOCKADDR_STORAGE>() as i32;
    // SAFETY: a socket that the borrow keeps open, the pointer to a live slice that is ours alone, of at least `len` bytes, and pointers to
    // two live locals: room for an address, and the size of that room.
    let received =
        unsafe { recvfrom(socket.as_raw_socket() as _, buf.as_mut_ptr(), len, 0, (&raw mut from).cast::<SOCKADDR>(), &raw mut from_len) };
    // The sender is filled in for a datagram that was cut, too.
    let received = received_or_cut(received, len)?;
    let from = match from.ss_family {
        AF_INET => {
            // SAFETY: a `SOCKADDR_STORAGE` has the size and the alignment for each kind of address, all its bytes are initialised, and any
            // bytes are a valid `SOCKADDR_IN`.
            let from = unsafe { (&raw const from).cast::<SOCKADDR_IN>().read() };
            // SAFETY: every member of this union is the same four bytes, valid as an integer.
            let ip = unsafe { from.sin_addr.S_un.S_addr };
            SocketAddrV4::new(Ipv4Addr::from(ip.to_ne_bytes()), u16::from_be(from.sin_port)).into()
        }
        AF_INET6 => {
            // SAFETY: as above, for a `SOCKADDR_IN6`.
            let from = unsafe { (&raw const from).cast::<SOCKADDR_IN6>().read() };
            // SAFETY: every member of these two unions covers the same bytes, valid as bytes and as an integer.
            let (ip, scope) = unsafe { (from.sin6_addr.u.Byte, from.Anonymous.sin6_scope_id) };
            SocketAddrV6::new(Ipv6Addr::from(ip), u16::from_be(from.sin6_port), from.sin6_flowinfo, scope).into()
        }
        _ => return Err(std::io::Error::new(std::io::ErrorKind::InvalidData, "a sender that is neither IPv4 nor IPv6")),
    };
    Ok((received, from))
}

/// The result of a receive into `len` bytes. Call it right after the receive: the error is the thread's last one.
#[cfg(windows)]
fn received_or_cut(received: i32, len: i32) -> std::io::Result<usize> {
    use windows_sys::Win32::Networking::WinSock::{WSAEMSGSIZE, WSAGetLastError};

    // Only `SOCKET_ERROR` is negative.
    if let Ok(received) = usize::try_from(received) {
        return Ok(received);
    }
    // SAFETY: only reads this thread's last error.
    match unsafe { WSAGetLastError() } {
        // The buffer is full, and the rest of the datagram is gone.
        WSAEMSGSIZE => Ok(len as usize),
        error => Err(std::io::Error::from_raw_os_error(error)),
    }
}
