//! Receiving and reading into memory that nobody has written yet: the free room of a `BytesMut`, or of any other [`BufMut`]. For std's calls it
//! has to be zeroed first.
//!
//! Each call writes behind what the buffer holds, and adds what came to its length; after an error the buffer holds what it held. How much room
//! there is, the buffer says: a `Vec` or a `BytesMut` without any makes some, a slice does not, and into no room comes nothing.

use std::fs::File;
use std::io;
use std::net::{SocketAddr, UdpSocket};

use adaptif_gatotkaca_runtime::bytes::BufMut;

use crate::socket::Socket;

/// The most that one call asks for: what Linux moves at most. macOS refuses to read more than an `i32` can count, and Windows counts in one.
const MOST: usize = 0x7fff_f000;

/// Has `read` write to the free room of `buf`, and adds what it wrote.
///
/// # Safety
///
/// `read` gets a pointer and how many bytes may be written there. It writes nowhere else, and the number that it returns is that of the bytes it
/// wrote, from the first on.
unsafe fn fill<R>(buf: &mut (impl BufMut + ?Sized), read: impl FnOnce(*mut u8, usize) -> io::Result<(usize, R)>) -> io::Result<(usize, R)> {
    let room = buf.chunk_mut();
    let (written, rest) = read(room.as_mut_ptr(), room.len().min(MOST))?;
    // SAFETY: by the caller's contract so many bytes of the room are written now.
    unsafe { buf.advance_mut(written) };
    Ok((written, rest))
}

/// Receives from a connected socket, once. Returns how many bytes came; from a stream, 0 is its end.
///
/// Does not wait on a non-blocking socket.
///
/// # Errors
///
/// The system's error, `WouldBlock` if there is nothing. On Windows also for a datagram that is longer than the room, as in std.
pub fn recv_buf(socket: &impl Socket, buf: &mut (impl BufMut + ?Sized)) -> io::Result<usize> {
    // SAFETY: `recv` keeps the contract of `fill`.
    unsafe { fill(buf, |room, len| Ok((imp::recv(socket, room, len, false)?, ()))) }.map(|(received, ())| received)
}

/// Receives one datagram, and who sent it.
///
/// Does not wait on a non-blocking socket.
///
/// # Errors
///
/// As [`recv_buf`].
pub fn recv_buf_from(socket: &UdpSocket, buf: &mut (impl BufMut + ?Sized)) -> io::Result<(usize, SocketAddr)> {
    // SAFETY: `recv_from` keeps the contract of `fill`.
    unsafe { fill(buf, |room, len| imp::recv_from(socket, room, len, false)) }
}

/// As [`recv_buf`], but a datagram that is longer than the room is cut to it, as on unix, where Windows would give an error.
///
/// # Errors
///
/// The system's error, `WouldBlock` if there is no datagram.
#[cfg(windows)]
pub fn recv_cut(socket: &UdpSocket, buf: &mut (impl BufMut + ?Sized)) -> io::Result<usize> {
    // SAFETY: `recv` keeps the contract of `fill`.
    unsafe { fill(buf, |room, len| Ok((imp::recv(socket, room, len, true)?, ()))) }.map(|(received, ())| received)
}

/// As [`recv_cut`], with the sender.
///
/// # Errors
///
/// As [`recv_cut`].
#[cfg(windows)]
pub fn recv_from_cut(socket: &UdpSocket, buf: &mut (impl BufMut + ?Sized)) -> io::Result<(usize, SocketAddr)> {
    // SAFETY: `recv_from` keeps the contract of `fill`.
    unsafe { fill(buf, |room, len| imp::recv_from(socket, room, len, true)) }
}

/// Receives one datagram of a Unix socket, and who sent it. Zeroes the room first: only std can make that address, and its call wants it so.
///
/// Does not wait on a non-blocking socket.
///
/// # Errors
///
/// The system's error, `WouldBlock` if there is no datagram.
#[cfg(unix)]
pub fn recv_buf_from_unix(
    socket: &std::os::unix::net::UnixDatagram,
    buf: &mut (impl BufMut + ?Sized),
) -> io::Result<(usize, std::os::unix::net::SocketAddr)> {
    // SAFETY: `zeroed` keeps the contract of `fill`.
    unsafe { fill(buf, |room, len| zeroed(room, len, |room| socket.recv_from(room), |(received, _)| *received)) }
        .map(|(received, (_, from))| (received, from))
}

/// Reads from the file's own position, once. Returns how many bytes came, 0 at the end of the file.
///
/// # Errors
///
/// The system's error.
pub fn read_buf(file: &File, buf: &mut (impl BufMut + ?Sized)) -> io::Result<usize> {
    // SAFETY: `read` keeps the contract of `fill`.
    unsafe { fill(buf, |room, len| Ok((imp::read(file, room, len)?, ()))) }.map(|(read, ())| read)
}

/// Reads at `offset`, once. Returns how many bytes came, 0 at the end of the file. The file's own position stays on unix and moves on Windows,
/// as with std's calls.
///
/// # Errors
///
/// The system's error.
pub fn read_buf_at(file: &File, buf: &mut (impl BufMut + ?Sized), offset: u64) -> io::Result<usize> {
    // SAFETY: `read_at` keeps the contract of `fill`.
    unsafe { fill(buf, |room, len| Ok((imp::read_at(file, room, len, offset)?, ()))) }.map(|(read, ())| read)
}

/// For a call of std's: zeroes the room, and lends it as a slice. `count` says how much of it a result has filled.
///
/// Keeps the contract of `fill` whatever `call` does: all of the room is written.
///
/// # Safety
///
/// `len` bytes may be written at `room`, and nobody else uses them meanwhile.
unsafe fn zeroed<R>(
    room: *mut u8,
    len: usize,
    call: impl FnOnce(&mut [u8]) -> io::Result<R>,
    count: impl FnOnce(&R) -> usize,
) -> io::Result<(usize, R)> {
    // SAFETY: by the caller's contract.
    unsafe { room.write_bytes(0, len) };
    // SAFETY: by the caller's contract, and written just now.
    let result = call(unsafe { std::slice::from_raw_parts_mut(room, len) })?;
    Ok((count(&result).min(len), result))
}

#[cfg(any(target_os = "linux", target_os = "android", target_os = "freebsd"))]
pub(crate) use imp::socket_addr;

#[cfg(unix)]
mod imp {
    use std::fs::File;
    use std::io;
    use std::mem;
    use std::net::{Ipv4Addr, Ipv6Addr, SocketAddr, SocketAddrV4, SocketAddrV6, UdpSocket};
    use std::os::fd::AsRawFd;

    use adaptif_gatotkaca_snap_contracts::error::SnapError;

    // With a file offset of 64 bits everywhere, as in std.
    #[cfg(not(any(all(target_os = "linux", not(target_env = "musl")), target_os = "android", target_os = "hurd")))]
    use libc::pread as pread64;
    #[cfg(any(all(target_os = "linux", not(target_env = "musl")), target_os = "android", target_os = "hurd"))]
    use libc::pread64;

    use crate::socket::Socket;

    /// The result of a call. Call it right after: the error is the thread's last one.
    fn check(count: libc::ssize_t) -> io::Result<usize> {
        // Only -1, which says that there is an error, is negative.
        usize::try_from(count).map_err(|_| io::Error::last_os_error())
    }

    /// # Safety
    /// `len` bytes may be written at `room`. So many as it returns are written then.
    pub(super) unsafe fn recv(socket: &impl Socket, room: *mut u8, len: usize, _: bool) -> io::Result<usize> {
        // SAFETY: a socket that the borrow keeps open, and the room of the caller's contract.
        check(unsafe { libc::recv(socket.raw(), room.cast(), len, 0) })
    }

    /// # Safety
    /// As [`recv`].
    pub(super) unsafe fn recv_from(socket: &UdpSocket, room: *mut u8, len: usize, _: bool) -> io::Result<(usize, SocketAddr)> {
        // SAFETY: all zeros is a valid `sockaddr_storage`.
        let mut from: libc::sockaddr_storage = unsafe { mem::zeroed() };
        let mut from_len = mem::size_of::<libc::sockaddr_storage>() as libc::socklen_t;
        // SAFETY: a socket that the borrow keeps open, the room of the caller's contract, and pointers to two live locals: room for an address,
        // and the size of that room.
        let received =
            check(unsafe { libc::recvfrom(socket.as_raw_fd(), room.cast(), len, 0, (&raw mut from).cast(), &raw mut from_len) })?;
        Ok((received, socket_addr(&from)?))
    }

    /// An address that the system wrote, of the other end of an IP socket.
    pub(crate) fn socket_addr(raw: &libc::sockaddr_storage) -> io::Result<SocketAddr> {
        Ok(match i32::from(raw.ss_family) {
            libc::AF_INET => {
                // SAFETY: a `sockaddr_storage` has the size and the alignment for each kind of address, all its bytes are initialised, and any
                // bytes are a valid `sockaddr_in`.
                let raw = unsafe { (&raw const *raw).cast::<libc::sockaddr_in>().read() };
                SocketAddrV4::new(Ipv4Addr::from(raw.sin_addr.s_addr.to_ne_bytes()), u16::from_be(raw.sin_port)).into()
            }
            libc::AF_INET6 => {
                // SAFETY: as above, for a `sockaddr_in6`.
                let raw = unsafe { (&raw const *raw).cast::<libc::sockaddr_in6>().read() };
                let ip = Ipv6Addr::from(raw.sin6_addr.s6_addr);
                SocketAddrV6::new(ip, u16::from_be(raw.sin6_port), raw.sin6_flowinfo, raw.sin6_scope_id).into()
            }
            _ => return Err(SnapError::AddressFamily.into()),
        })
    }

    /// # Safety
    /// As [`recv`].
    pub(super) unsafe fn read(file: &File, room: *mut u8, len: usize) -> io::Result<usize> {
        // SAFETY: a file that the borrow keeps open, and the room of the caller's contract.
        check(unsafe { libc::read(file.as_raw_fd(), room.cast(), len) })
    }

    /// # Safety
    /// As [`recv`].
    pub(super) unsafe fn read_at(file: &File, room: *mut u8, len: usize, offset: u64) -> io::Result<usize> {
        // An offset past what the system can count becomes negative, which it refuses, as in std.
        // SAFETY: as in `read`.
        check(unsafe { pread64(file.as_raw_fd(), room.cast(), len, offset as _) })
    }
}

#[cfg(windows)]
mod imp {
    use std::fs::File;
    use std::io::{self, Read};
    use std::mem;
    use std::net::{Ipv4Addr, Ipv6Addr, SocketAddr, SocketAddrV4, SocketAddrV6, UdpSocket};
    use std::os::windows::fs::FileExt;
    use std::os::windows::io::AsRawSocket;

    use adaptif_gatotkaca_snap_contracts::error::SnapError;
    use windows_sys::Win32::Networking::WinSock::{
        self, AF_INET, AF_INET6, SOCKADDR, SOCKADDR_IN, SOCKADDR_IN6, SOCKADDR_STORAGE, WSAEMSGSIZE, WSAESHUTDOWN, WSAGetLastError,
    };

    use crate::socket::Socket;

    /// The result of a receive into `len` bytes. Call it right after the receive: the error is the thread's last one. `cut`: a datagram that did
    /// not fit counts as received.
    fn check(received: i32, len: i32, cut: bool) -> io::Result<usize> {
        // Only `SOCKET_ERROR` is negative.
        if let Ok(received) = usize::try_from(received) {
            return Ok(received);
        }
        // SAFETY: only reads this thread's last error.
        match unsafe { WSAGetLastError() } {
            // The room is full, and the rest of the datagram is gone.
            WSAEMSGSIZE if cut => Ok(len as usize),
            // Reading was shut down here: that is the end, as on unix and in std.
            WSAESHUTDOWN => Ok(0),
            error => Err(io::Error::from_raw_os_error(error)),
        }
    }

    /// # Safety
    /// `len` bytes may be written at `room`. So many as it returns are written then.
    pub(super) unsafe fn recv(socket: &impl Socket, room: *mut u8, len: usize, cut: bool) -> io::Result<usize> {
        let len = i32::try_from(len).unwrap_or(i32::MAX);
        // SAFETY: a socket that the borrow keeps open, and the room of the caller's contract, of at least `len` bytes.
        check(unsafe { WinSock::recv(socket.raw() as _, room, len, 0) }, len, cut)
    }

    /// # Safety
    /// As [`recv`].
    pub(super) unsafe fn recv_from(socket: &UdpSocket, room: *mut u8, len: usize, cut: bool) -> io::Result<(usize, SocketAddr)> {
        let len = i32::try_from(len).unwrap_or(i32::MAX);
        // SAFETY: all zeros is a valid `SOCKADDR_STORAGE`.
        let mut from: SOCKADDR_STORAGE = unsafe { mem::zeroed() };
        let mut from_len = mem::size_of::<SOCKADDR_STORAGE>() as i32;
        // SAFETY: a socket that the borrow keeps open, the room of the caller's contract, of at least `len` bytes, and pointers to two live
        // locals: room for an address, and the size of that room.
        let received =
            unsafe { WinSock::recvfrom(socket.as_raw_socket() as _, room, len, 0, (&raw mut from).cast::<SOCKADDR>(), &raw mut from_len) };
        // The sender is filled in for a datagram that was cut, too.
        let received = check(received, len, cut)?;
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
            _ => return Err(SnapError::AddressFamily.into()),
        };
        Ok((received, from))
    }

    // For files std's calls do: only they know how to read a file that was opened for overlapped I/O.

    /// # Safety
    /// As [`recv`].
    pub(super) unsafe fn read(mut file: &File, room: *mut u8, len: usize) -> io::Result<usize> {
        // SAFETY: the room of the caller's contract, which is the caller's alone.
        unsafe { super::zeroed(room, len, |room| file.read(room), |read| *read) }.map(|(read, _)| read)
    }

    /// # Safety
    /// As [`recv`].
    pub(super) unsafe fn read_at(file: &File, room: *mut u8, len: usize, offset: u64) -> io::Result<usize> {
        // SAFETY: as in `read`.
        unsafe { super::zeroed(room, len, |room| file.seek_read(room, offset), |read| *read) }.map(|(read, _)| read)
    }
}
