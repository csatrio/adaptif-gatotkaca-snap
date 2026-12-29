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
        Err(adaptif_gatotkaca_snap_contracts::error::SnapError::Unsupported.into())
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
