//! TCP.

use std::fmt;
use std::io;
use std::net::SocketAddr;
use std::sync::{Mutex, PoisonError};

use adaptif_gatotkaca_runtime::net::{GatotkacaListener, GatotkacaNet, GatotkacaTcpStream};
use adaptif_gatotkaca_snap::{SnapNet, net};
use adaptif_gatotkaca_snap_io::{Async, ListenConfig, bind_tcp};

use super::addr::{ToSocketAddrs, resolve};

/// A TCP connection.
pub struct TcpStream(net::TcpStream);

super::stream_io!(TcpStream);

impl TcpStream {
    /// Connects to the first address that answers.
    ///
    /// # Errors
    ///
    /// The error of the last address, `InvalidInput` if there is none.
    pub async fn connect<A: ToSocketAddrs>(addr: A) -> io::Result<Self> {
        let addrs = resolve(&addr).await?;
        let net = SnapNet::new(&crate::current());
        let mut last = None;
        for addr in addrs {
            match net.connect_tcp(addr).await {
                Ok(stream) => return Ok(Self(stream)),
                Err(error) => last = Some(error),
            }
        }
        Err(last.unwrap_or_else(|| io::Error::new(io::ErrorKind::InvalidInput, "could not connect to any of the addresses")))
    }

    /// Takes over a connection of std's.
    ///
    /// # Errors
    ///
    /// The system's error.
    ///
    /// # Panics
    ///
    /// Panics outside a runtime.
    #[track_caller]
    pub fn from_std(stream: std::net::TcpStream) -> io::Result<Self> {
        Async::new(crate::current().reactors(), stream).map(|stream| Self(net::Stream::new(stream)))
    }

    /// The connection as std's. It stays non-blocking.
    ///
    /// # Errors
    ///
    /// None here.
    pub fn into_std(self) -> io::Result<std::net::TcpStream> {
        self.0.into_socket()
    }

    /// This end's address.
    ///
    /// # Errors
    ///
    /// The system's error.
    pub fn local_addr(&self) -> io::Result<SocketAddr> {
        self.0.local_addr()
    }

    /// The other end's address.
    ///
    /// # Errors
    ///
    /// The system's error.
    pub fn peer_addr(&self) -> io::Result<SocketAddr> {
        self.0.peer_addr()
    }

    /// Whether small writes are sent at once.
    ///
    /// # Errors
    ///
    /// The system's error.
    pub fn nodelay(&self) -> io::Result<bool> {
        self.0.nodelay()
    }

    /// Sends small writes at once, or not.
    ///
    /// # Errors
    ///
    /// The system's error.
    pub fn set_nodelay(&self, nodelay: bool) -> io::Result<()> {
        self.0.set_nodelay(nodelay)
    }
}

impl fmt::Debug for TcpStream {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.0.fmt(f)
    }
}

/// A listening socket. From [`TcpSocket::listen`].
#[derive(Debug)]
pub struct TcpListener(net::TcpListener);

impl TcpListener {
    /// The next connection.
    ///
    /// # Errors
    ///
    /// The system's error.
    pub async fn accept(&self) -> io::Result<(TcpStream, SocketAddr)> {
        self.0.accept().await.map(|(stream, peer)| (TcpStream(stream), peer))
    }

    /// The address it listens on.
    ///
    /// # Errors
    ///
    /// The system's error.
    pub fn local_addr(&self) -> io::Result<SocketAddr> {
        self.0.local_addr()
    }
}

/// A socket that is not listening yet.
///
/// std has no such thing, so this one collects its options, and [`listen`](Self::listen) opens, binds and listens: an address that is taken
/// is an error there, where tokio's is one of [`bind`](Self::bind).
#[derive(Debug)]
pub struct TcpSocket {
    v4: bool,
    options: Mutex<Options>,
}

#[derive(Debug, Clone, Copy, Default)]
struct Options {
    addr: Option<SocketAddr>,
    reuse_addr: bool,
    reuse_port: bool,
}

impl TcpSocket {
    /// For IPv4.
    ///
    /// # Errors
    ///
    /// None here.
    pub fn new_v4() -> io::Result<Self> {
        Ok(Self { v4: true, options: Mutex::default() })
    }

    /// For IPv6.
    ///
    /// # Errors
    ///
    /// None here.
    pub fn new_v6() -> io::Result<Self> {
        Ok(Self { v4: false, options: Mutex::default() })
    }

    fn options(&self) -> std::sync::MutexGuard<'_, Options> {
        self.options.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Whether to listen although old connections of the address linger.
    ///
    /// # Errors
    ///
    /// None here.
    pub fn set_reuseaddr(&self, reuseaddr: bool) -> io::Result<()> {
        self.options().reuse_addr = reuseaddr;
        Ok(())
    }

    /// Whether several sockets may listen on the address.
    ///
    /// # Errors
    ///
    /// None here.
    #[cfg(unix)]
    pub fn set_reuseport(&self, reuseport: bool) -> io::Result<()> {
        self.options().reuse_port = reuseport;
        Ok(())
    }

    /// Chooses the address.
    ///
    /// # Errors
    ///
    /// `InvalidInput` for an address of the other family, or a second one.
    pub fn bind(&self, addr: SocketAddr) -> io::Result<()> {
        let mut options = self.options();
        if addr.is_ipv4() != self.v4 || options.addr.is_some() {
            return Err(io::ErrorKind::InvalidInput.into());
        }
        options.addr = Some(addr);
        Ok(())
    }

    /// Opens the socket and listens. `backlog` connections may wait to be accepted.
    ///
    /// # Errors
    ///
    /// The system's error. `Unsupported` without an address, or on unix without [`set_reuseaddr`](Self::set_reuseaddr): snap's
    /// listeners always have it there, as std's.
    pub fn listen(self, backlog: u32) -> io::Result<TcpListener> {
        let Options { addr, reuse_addr, reuse_port } = *self.options();
        let Some(addr) = addr else {
            return Err(io::Error::new(io::ErrorKind::Unsupported, "the socket has no address: call `bind` first"));
        };
        if reuse_addr != cfg!(unix) {
            return Err(io::Error::new(io::ErrorKind::Unsupported, "SO_REUSEADDR is on for every listener on unix, and off elsewhere"));
        }
        let listener = bind_tcp(crate::current().reactors(), addr, ListenConfig { reuse_port, backlog: Some(backlog) })?;
        Ok(TcpListener(listener.into()))
    }
}
