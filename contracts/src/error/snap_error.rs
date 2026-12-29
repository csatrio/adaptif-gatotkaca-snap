//! The list, and what each is as an error of std's.

use std::error::Error;
use std::fmt;
use std::io::{self, ErrorKind, Read, Write};
use std::net::{SocketAddr, TcpStream};

use super::errno::{ERRNO, Errno};

/// What snap itself refuses, or tells of. Plain data: to make one, copy it and compare it costs nothing.
///
/// Callers get it as an [`io::Error`], which never allocates. An `io::Error` with a text of its own would, so its text is that of its kind or of
/// its number. The exceptions are those that std has as constants with a text: they are std's own.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
#[non_exhaustive]
pub enum SnapError {
    /// The runtime is shut down. The kind `NotConnected`, as for a closed ring of `adaptif-gatotkaca-iouring`.
    ShutDown,
    /// The system gave no thread to run it on. The kind `ResourceBusy`, and not `WouldBlock`, which would tell a reader to wait.
    NoThread,
    /// It would have to wait and may not, or no longer. The system's number for it (`EAGAIN`, `WSAEWOULDBLOCK`), whose kind is `WouldBlock`.
    WouldBlock,
    /// A limit of time is over. The kind `TimedOut`.
    TimedOut,
    /// The reactor of a socket has no timers, so no limits of time. The kind `Unsupported`.
    NoTimers,
    /// The system does not have it, or snap does not know it there. The kind `Unsupported`.
    Unsupported,
    /// An argument that cannot be right; the function called says which ones are. The kind `InvalidInput`.
    InvalidArgument,
    /// There is no address to connect or bind to. Std's own error, of the kind `InvalidInput`.
    NoAddress,
    /// An address that is neither IPv4 nor IPv6. The system's number for it (`EAFNOSUPPORT`).
    AddressFamily,
    /// The name of a Unix socket is too long. The system's number for it (`ENAMETOOLONG`).
    NameTooLong,
    /// The socket has another handle. The kind `ResourceBusy`.
    SocketInUse,
    /// More runtimes listen for signals than there are places. The kind `QuotaExceeded`.
    TooManyListeners,
    /// It ended before the buffer was full. Std's own error, of the kind `UnexpectedEof`.
    UnexpectedEof,
    /// Nothing is taken any more, and there is more to write. Std's own error, of the kind `WriteZero`.
    WriteZero,
}

impl fmt::Display for SnapError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::ShutDown => "the runtime is shut down",
            Self::NoThread => "the system refused to start a thread",
            Self::WouldBlock => "it would have to wait",
            Self::TimedOut => "the time limit is over",
            Self::NoTimers => "the reactor of this socket has no timers",
            Self::Unsupported => "not supported on this system",
            Self::InvalidArgument => "an argument is invalid",
            Self::NoAddress => "there is no address",
            Self::AddressFamily => "the address is neither IPv4 nor IPv6",
            Self::NameTooLong => "the name of the socket is too long",
            Self::SocketInUse => "the socket is in use elsewhere",
            Self::TooManyListeners => "too many runtimes listen for signals",
            Self::UnexpectedEof => "it ended before the buffer was full",
            Self::WriteZero => "nothing is taken any more",
        })
    }
}

impl Error for SnapError {}

impl From<SnapError> for io::Error {
    #[cold]
    fn from(error: SnapError) -> Self {
        match error {
            SnapError::ShutDown => ErrorKind::NotConnected.into(),
            SnapError::NoThread | SnapError::SocketInUse => ErrorKind::ResourceBusy.into(),
            SnapError::WouldBlock => numbered(|errno| errno.again, ErrorKind::WouldBlock),
            SnapError::TimedOut => ErrorKind::TimedOut.into(),
            SnapError::NoTimers | SnapError::Unsupported => ErrorKind::Unsupported.into(),
            SnapError::InvalidArgument => ErrorKind::InvalidInput.into(),
            SnapError::AddressFamily => numbered(|errno| errno.family, ErrorKind::InvalidInput),
            SnapError::NameTooLong => numbered(|errno| errno.name, ErrorKind::InvalidInput),
            SnapError::TooManyListeners => ErrorKind::QuotaExceeded.into(),
            // Nothing is opened: there is nowhere to connect to.
            SnapError::NoAddress => of_std(TcpStream::connect(&[] as &[SocketAddr]), ErrorKind::InvalidInput),
            SnapError::UnexpectedEof => of_std(io::empty().read_exact(&mut [0]), ErrorKind::UnexpectedEof),
            SnapError::WriteZero => {
                let mut full: &mut [u8] = &mut [];
                of_std(full.write_all(&[0]), ErrorKind::WriteZero)
            }
        }
    }
}

/// The error with the system's number, or of the `kind` where that is not known.
fn numbered(number: impl Fn(Errno) -> i32, kind: ErrorKind) -> io::Error {
    ERRNO.map_or_else(|| kind.into(), |errno| io::Error::from_raw_os_error(number(errno)))
}

/// The error of a call that can only fail. Std's constants with a text are private, and such a call is the way to one: `io::const_error!`, which
/// would make our own, is unstable.
fn of_std<T>(failed: io::Result<T>, kind: ErrorKind) -> io::Error {
    failed.err().unwrap_or_else(|| kind.into())
}
