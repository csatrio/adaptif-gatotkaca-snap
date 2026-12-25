//! What differs between unix and Windows.

#[cfg(unix)]
mod imp {
    use std::os::fd::{AsRawFd, BorrowedFd, RawFd};

    pub(crate) fn raw(socket: &impl AsRawFd) -> RawFd {
        socket.as_raw_fd()
    }

    /// # Safety
    /// `raw` is open for as long as the borrow lives.
    pub(crate) unsafe fn borrow(raw: &RawFd) -> BorrowedFd<'_> {
        // SAFETY: the caller's contract.
        unsafe { BorrowedFd::borrow_raw(*raw) }
    }
}

#[cfg(windows)]
mod imp {
    use std::os::windows::io::{AsRawSocket, BorrowedSocket, RawSocket};

    pub(crate) fn raw(socket: &impl AsRawSocket) -> RawSocket {
        socket.as_raw_socket()
    }

    /// # Safety
    /// `raw` is open for as long as the borrow lives.
    pub(crate) unsafe fn borrow(raw: &RawSocket) -> BorrowedSocket<'_> {
        // SAFETY: the caller's contract.
        unsafe { BorrowedSocket::borrow_raw(*raw) }
    }
}

pub(crate) use imp::{borrow, raw};

/// Who was at the other end when the stream was connected, as the kernel saw it.
///
/// # Errors
///
/// The system's error.
#[cfg(any(target_os = "linux", target_os = "android"))]
pub fn peer_credentials(stream: &std::os::unix::net::UnixStream) -> std::io::Result<adaptif_gatotkaca_runtime::net::UnixCredentials> {
    let peer = rustix::net::sockopt::socket_peercred(stream)?;
    Ok(adaptif_gatotkaca_runtime::net::UnixCredentials::new(peer.uid.as_raw(), peer.gid.as_raw(), Some(peer.pid.as_raw_nonzero().get())))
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
