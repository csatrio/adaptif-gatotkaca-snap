//! Unix-domain sockets.

use std::fmt;
use std::io;

use adaptif_gatotkaca_runtime::net::{GatotkacaListener, GatotkacaNet, GatotkacaUnixStream, UnixCredentials};
use adaptif_gatotkaca_snap::{SnapNet, net};
use adaptif_gatotkaca_snap_io::Async;

/// An address: a path, or none.
#[derive(Clone)]
pub struct SocketAddr(std::os::unix::net::SocketAddr);

impl SocketAddr {
    /// Whether it has no name.
    pub fn is_unnamed(&self) -> bool {
        self.0.is_unnamed()
    }

    /// Its path, if it has one.
    pub fn as_pathname(&self) -> Option<&std::path::Path> {
        self.0.as_pathname()
    }
}

impl fmt::Debug for SocketAddr {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.0.fmt(f)
    }
}

impl From<std::os::unix::net::SocketAddr> for SocketAddr {
    fn from(addr: std::os::unix::net::SocketAddr) -> Self {
        Self(addr)
    }
}

impl From<SocketAddr> for std::os::unix::net::SocketAddr {
    fn from(addr: SocketAddr) -> Self {
        addr.0
    }
}

/// Who is at the other end.
#[derive(Copy, Clone, Eq, PartialEq, Hash, Debug)]
pub struct UCred(UnixCredentials);

impl UCred {
    /// The user.
    pub fn uid(&self) -> u32 {
        self.0.uid
    }

    /// The group.
    pub fn gid(&self) -> u32 {
        self.0.gid
    }

    /// The process, where the system tells.
    pub fn pid(&self) -> Option<i32> {
        self.0.pid
    }
}

/// A Unix-domain connection.
pub struct UnixStream(net::UnixStream);

super::stream_io!(UnixStream);

impl UnixStream {
    /// Connects to `addr`.
    ///
    /// # Errors
    ///
    /// The system's error.
    pub async fn connect_addr(addr: &SocketAddr) -> io::Result<Self> {
        SnapNet::new(&crate::current()).connect_unix(&addr.0).await.map(Self)
    }

    /// Two streams connected to each other.
    ///
    /// # Errors
    ///
    /// The system's error.
    ///
    /// # Panics
    ///
    /// Panics outside a runtime.
    #[track_caller]
    pub fn pair() -> io::Result<(Self, Self)> {
        SnapNet::new(&crate::current()).unix_stream_pair().map(|(left, right)| (Self(left), Self(right)))
    }

    /// This end's address.
    ///
    /// # Errors
    ///
    /// The system's error.
    pub fn local_addr(&self) -> io::Result<SocketAddr> {
        self.0.local_addr().map(SocketAddr)
    }

    /// The other end's address.
    ///
    /// # Errors
    ///
    /// The system's error.
    pub fn peer_addr(&self) -> io::Result<SocketAddr> {
        self.0.peer_addr().map(SocketAddr)
    }

    /// Who is at the other end.
    ///
    /// # Errors
    ///
    /// The system's error.
    pub fn peer_cred(&self) -> io::Result<UCred> {
        self.0.peer_cred().map(UCred)
    }
}

impl fmt::Debug for UnixStream {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.0.fmt(f)
    }
}

/// A Unix-domain listener.
#[derive(Debug)]
pub struct UnixListener(net::UnixListener);

impl UnixListener {
    /// Listens on `addr`.
    ///
    /// # Errors
    ///
    /// The system's error.
    ///
    /// # Panics
    ///
    /// Panics outside a runtime.
    #[track_caller]
    pub fn bind_addr(addr: &SocketAddr) -> io::Result<Self> {
        let listener = std::os::unix::net::UnixListener::bind_addr(&addr.0)?;
        Async::new(crate::current().reactors(), listener).map(|listener| Self(listener.into()))
    }

    /// The next connection.
    ///
    /// # Errors
    ///
    /// The system's error.
    pub async fn accept(&self) -> io::Result<(UnixStream, SocketAddr)> {
        self.0.accept().await.map(|(stream, peer)| (UnixStream(stream), SocketAddr(peer)))
    }

    /// The address it listens on.
    ///
    /// # Errors
    ///
    /// The system's error.
    pub fn local_addr(&self) -> io::Result<SocketAddr> {
        self.0.local_addr().map(SocketAddr)
    }
}
