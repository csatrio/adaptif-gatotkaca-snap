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

/// Asks whether a poller has events, without taking them.
///
/// On Apple's systems a wait of no time that finds nothing takes 12 µs (macOS 15, measured; `kevent` with a zero `timespec`), so a look
/// between two tasks would cost that much. `kevent64` has a flag that returns at once, in 0.15 µs, but it takes what it finds. So a
/// second kqueue watches the poller, level-triggered, and is asked with that flag: its one event says that the poller has some, and
/// stays until they were taken there.
#[cfg(target_vendor = "apple")]
#[cfg_attr(snap_sentry, allow(dead_code, reason = "the timers are for the nested pollers"))]
mod apple {
    use std::ffi::{c_int, c_uint, c_void};
    use std::io;
    use std::os::fd::{AsRawFd, FromRawFd, OwnedFd};
    use std::ptr;
    use std::time::Duration;

    use polling::Poller;

    /// `struct kevent64_s` of `<sys/event.h>`.
    #[repr(C)]
    struct Kevent64 {
        ident: u64,
        filter: i16,
        flags: u16,
        fflags: u32,
        data: i64,
        udata: u64,
        ext: [u64; 2],
    }

    /// `struct kevent` of `<sys/event.h>`: what `polling` talks to its kqueues with. A kqueue takes one of the two for life.
    #[repr(C)]
    struct Kevent {
        ident: usize,
        filter: i16,
        flags: u16,
        fflags: u32,
        data: isize,
        udata: *mut c_void,
    }

    const EVFILT_READ: i16 = -1;
    const EVFILT_TIMER: i16 = -7;
    const EV_ADD: u16 = 0x1;
    const EV_DELETE: u16 = 0x2;
    const EV_ONESHOT: u16 = 0x10;
    const NOTE_USECONDS: u32 = 0x2;
    /// Without it the system fires a timer up to a millisecond late, to save power.
    const NOTE_CRITICAL: u32 = 0x20;
    const KEVENT_FLAG_IMMEDIATE: c_uint = 0x1;
    const F_SETFD: c_int = 2;
    const FD_CLOEXEC: c_int = 1;

    unsafe extern "C" {
        fn kqueue() -> c_int;
        fn kevent64(
            kq: c_int,
            changes: *const Kevent64,
            change_count: c_int,
            events: *mut Kevent64,
            event_count: c_int,
            flags: c_uint,
            timeout: *const c_void,
        ) -> c_int;
        fn kevent(
            kq: c_int,
            changes: *const Kevent,
            change_count: c_int,
            events: *mut Kevent,
            event_count: c_int,
            timeout: *const c_void,
        ) -> c_int;
        fn fcntl(fd: c_int, command: c_int, ...) -> c_int;
    }

    /// A kqueue that watches one poller.
    #[derive(Debug)]
    pub(crate) struct Peek(OwnedFd);

    impl Peek {
        /// For `poller`, which has to be dropped after it.
        pub(crate) fn new(poller: &Poller) -> io::Result<Self> {
            // SAFETY: no arguments.
            let kq = unsafe { kqueue() };
            if kq < 0 {
                return Err(io::Error::last_os_error());
            }
            // SAFETY: a new descriptor that nothing else owns.
            let kq = unsafe { OwnedFd::from_raw_fd(kq) };
            // SAFETY: an open descriptor and a flag.
            unsafe { fcntl(kq.as_raw_fd(), F_SETFD, FD_CLOEXEC) };
            let watch = Kevent64 {
                ident: poller.as_raw_fd() as u64,
                filter: EVFILT_READ,
                flags: EV_ADD,
                fflags: 0,
                data: 0,
                udata: 0,
                ext: [0; 2],
            };
            // SAFETY: two open descriptors, one change that is read, no room for events, and no time.
            let done = unsafe { kevent64(kq.as_raw_fd(), &raw const watch, 1, ptr::null_mut(), 0, 0, ptr::null()) };
            if done < 0 { Err(io::Error::last_os_error()) } else { Ok(Self(kq)) }
        }

        /// `false` only if a wait of no time on the poller would find nothing.
        pub(crate) fn has_events(&self) -> bool {
            let mut event = Kevent64 { ident: 0, filter: 0, flags: 0, fflags: 0, data: 0, udata: 0, ext: [0; 2] };
            // SAFETY: an open descriptor, no changes, and room for the one event that is written.
            let found = unsafe { kevent64(self.0.as_raw_fd(), ptr::null(), 0, &raw mut event, 1, KEVENT_FLAG_IMMEDIATE, ptr::null()) };
            // An error: the poller is asked itself.
            found != 0
        }
    }

    /// Sets timer `id` of `poller` to fire once after `time`, reported with `key` as a readable event, or takes it out. Not through
    /// `polling`, whose timer cannot ask for one that is on time, and counts less than a millisecond as none (rustix 1.1.7).
    pub(crate) fn set_timer(poller: &Poller, id: usize, key: usize, time: Option<Duration>) {
        let timer = match time {
            Some(time) => Kevent {
                ident: id,
                filter: EVFILT_TIMER,
                flags: EV_ADD | EV_ONESHOT,
                fflags: NOTE_USECONDS | NOTE_CRITICAL,
                data: isize::try_from(time.as_micros()).unwrap_or(isize::MAX).max(1),
                // Not a pointer: the key, which comes back with the event.
                udata: ptr::without_provenance_mut(key),
            },
            None => Kevent { ident: id, filter: EVFILT_TIMER, flags: EV_DELETE, fflags: 0, data: 0, udata: ptr::null_mut() },
        };
        // SAFETY: an open descriptor, one change that is read, no room for events, and no time. An error is not told: a timer that
        // is taken out may have fired already.
        unsafe { kevent(poller.as_raw_fd(), &raw const timer, 1, ptr::null_mut(), 0, ptr::null()) };
    }
}

#[cfg(target_vendor = "apple")]
pub(crate) use apple::Peek;
#[cfg(all(target_vendor = "apple", not(snap_sentry)))]
pub(crate) use apple::set_timer;

/// Elsewhere a wait of no time is quick: the poller is asked itself.
#[cfg(not(target_vendor = "apple"))]
mod peek {
    use std::io;

    use polling::Poller;

    #[derive(Debug)]
    pub(crate) struct Peek;

    impl Peek {
        pub(crate) fn new(_: &Poller) -> io::Result<Self> {
            Ok(Self)
        }

        pub(crate) fn has_events(&self) -> bool {
            true
        }
    }
}

#[cfg(not(target_vendor = "apple"))]
pub(crate) use peek::Peek;
