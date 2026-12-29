//! Sockets for messages.

use std::fmt;
use std::io;
use std::marker::PhantomData;
use std::net::{Ipv4Addr, Ipv6Addr, SocketAddr, ToSocketAddrs};
use std::sync::Arc;
use std::task::{Context, Poll};
use std::time::Duration;

use adaptif_gatotkaca_runtime::bytes::{BufMut, Bytes};
use adaptif_gatotkaca_runtime::net::GatotkacaDatagramSocket;
#[cfg(unix)]
use adaptif_gatotkaca_runtime::net::UnixSocketAddr;
use adaptif_gatotkaca_snap_contracts::socket::SocketOptions;
use adaptif_gatotkaca_snap_io::{Async, Ready, Socket, bind_udp};
// What the interface wants of a datagram that is longer than the buffer, which is that it is cut, needs calls of our own on Windows.
#[cfg(not(windows))]
use adaptif_gatotkaca_snap_io::{recv_buf as recv_cut, recv_buf_from as recv_from_cut};
#[cfg(unix)]
use adaptif_gatotkaca_snap_io::{recv_buf, recv_buf_from_unix};
#[cfg(windows)]
use adaptif_gatotkaca_snap_io::{recv_cut, recv_from_cut};

use super::shape::{AsInterface, AsStd, Shape};
use super::shared::{Direction, Shared};
use super::{as_std, first, limited, socket};
use crate::fs::with_spare;
use crate::handle::SnapHandle;

/// A socket for messages.
pub struct Datagram<T: Socket, S: Shape = AsStd>(Arc<Shared<T>>, PhantomData<fn() -> S>);

/// A UDP socket: [`std::net::UdpSocket`].
///
/// A message that is longer than the buffer is cut, and the rest is lost. On Windows that is an error of the calls that are named as in the standard
/// library, as it is there.
pub type UdpSocket = Datagram<std::net::UdpSocket>;
/// A Unix-domain socket for messages: [`std::os::unix::net::UnixDatagram`].
///
/// Unlike UDP none is lost on the way, and none comes before an earlier one: a send waits while the peer has no room. A message that is longer than
/// the buffer is cut.
#[cfg(unix)]
pub type UnixDatagram = Datagram<std::os::unix::net::UnixDatagram>;

impl<T: Socket, S: Shape> Datagram<T, S> {
    fn with(shared: Arc<Shared<T>>) -> Self {
        Self(shared, PhantomData)
    }

    fn shared(&self) -> &Arc<Shared<T>> {
        &self.0
    }

    fn into_shared(self) -> Arc<Shared<T>> {
        self.0
    }

    /// A socket that was just made with `options`, among which can be limits of time.
    fn made(handle: &SnapHandle, socket: T, options: &SocketOptions) -> io::Result<Self> {
        let shared = Shared::new(Async::new(handle.reactor(), socket)?);
        if !options.is_empty() {
            shared.adopt_limits()?;
        }
        Ok(Self::with(Arc::new(shared)))
    }

    async fn receive<R>(&self, op: impl FnMut(&T) -> io::Result<R>) -> io::Result<R> {
        self.0.run(Direction::Read, op).await
    }
}

socket! { Datagram:
    std::net::UdpSocket, SocketAddr;
    #[cfg(unix)]
    std::os::unix::net::UnixDatagram, UnixSocketAddr;
}
limited! { Datagram:
    std::net::UdpSocket, SocketAddr;
    #[cfg(unix)]
    std::os::unix::net::UnixDatagram, UnixSocketAddr;
}

impl<S: Shape> Datagram<std::net::UdpSocket, S> {
    async fn transmit<R>(&self, op: impl FnMut(&std::net::UdpSocket) -> io::Result<R>) -> io::Result<R> {
        self.0.run(Direction::Write, op).await
    }
}

#[cfg(unix)]
impl<S: Shape> Datagram<std::os::unix::net::UnixDatagram, S> {
    async fn transmit<R>(&self, op: impl FnMut(&std::os::unix::net::UnixDatagram) -> io::Result<R>) -> io::Result<R> {
        self.0.send_message(op).await
    }
}

impl UdpSocket {
    /// Binds to the first of the addresses that can be bound, as in the standard library. The `options` are set before.
    ///
    /// # Errors
    ///
    /// The system's error for the last address, `InvalidInput` without one.
    pub fn bind(handle: &SnapHandle, address: impl ToSocketAddrs, options: &SocketOptions) -> io::Result<Self> {
        Self::made(handle, first(address, |address| bind_udp(address, options))?, options)
    }

    /// Sends `buf` as one message to the first of the addresses, as in the standard library.
    ///
    /// # Errors
    ///
    /// The system's error, `InvalidInput` without an address, `WouldBlock` once a limit of time is over or in non-blocking mode.
    pub async fn send_to(&self, buf: &[u8], address: impl ToSocketAddrs) -> io::Result<usize> {
        match address.to_socket_addrs()?.next() {
            Some(address) => self.transmit(|socket| socket.send_to(buf, address)).await,
            // Std refuses it, in its own words.
            None => self.get_ref().send_to(buf, &[] as &[SocketAddr]),
        }
    }

    /// As [`recv`](Self::recv), but the message stays for the next receive.
    ///
    /// # Errors
    ///
    /// As [`recv`](Self::recv).
    pub async fn peek(&self, buf: &mut [u8]) -> io::Result<usize> {
        self.receive(|socket| socket.peek(buf)).await
    }

    /// As [`recv_from`](Self::recv_from), but the message stays for the next receive.
    ///
    /// # Errors
    ///
    /// As [`recv`](Self::recv).
    pub async fn peek_from(&self, buf: &mut [u8]) -> io::Result<(usize, SocketAddr)> {
        self.receive(|socket| socket.peek_from(buf)).await
    }

    as_std! { std::net::UdpSocket:
        connect(address: impl ToSocketAddrs) -> ();
        set_broadcast(broadcast: bool) -> ();
        broadcast() -> bool;
        set_multicast_loop_v4(on: bool) -> ();
        multicast_loop_v4() -> bool;
        set_multicast_ttl_v4(ttl: u32) -> ();
        multicast_ttl_v4() -> u32;
        set_multicast_loop_v6(on: bool) -> ();
        multicast_loop_v6() -> bool;
        join_multicast_v4(group: &Ipv4Addr, interface: &Ipv4Addr) -> ();
        join_multicast_v6(group: &Ipv6Addr, interface: u32) -> ();
        leave_multicast_v4(group: &Ipv4Addr, interface: &Ipv4Addr) -> ();
        leave_multicast_v6(group: &Ipv6Addr, interface: u32) -> ();
        set_ttl(ttl: u32) -> ();
        ttl() -> u32;
    }
}

#[cfg(unix)]
impl UnixDatagram {
    /// A socket at `path`, where it is created. The `options` are set before.
    ///
    /// # Errors
    ///
    /// The system's error, `InvalidInput` for a path that is too long.
    pub fn bind(handle: &SnapHandle, path: impl AsRef<std::path::Path>, options: &SocketOptions) -> io::Result<Self> {
        Self::bind_addr(handle, &UnixSocketAddr::from_pathname(path)?, options)
    }

    /// A socket at `address`, such as an abstract one.
    ///
    /// # Errors
    ///
    /// The system's error.
    pub fn bind_addr(handle: &SnapHandle, address: &UnixSocketAddr, options: &SocketOptions) -> io::Result<Self> {
        Self::made(handle, adaptif_gatotkaca_snap_io::bind_unix_datagram(address, options)?, options)
    }

    /// A socket without a name, which nobody can send to.
    ///
    /// # Errors
    ///
    /// The system's error.
    pub fn unbound(handle: &SnapHandle) -> io::Result<Self> {
        Async::new(handle.reactor(), std::os::unix::net::UnixDatagram::unbound()?).map(Self::from)
    }

    /// Two sockets that are connected to each other, without a name.
    ///
    /// # Errors
    ///
    /// The system's error.
    pub fn pair(handle: &SnapHandle) -> io::Result<(Self, Self)> {
        let (one, other) = std::os::unix::net::UnixDatagram::pair()?;
        Ok((Async::new(handle.reactor(), one)?.into(), Async::new(handle.reactor(), other)?.into()))
    }

    /// Sends `buf` as one message to the socket at `path`.
    ///
    /// # Errors
    ///
    /// As [`send_to_addr`](Self::send_to_addr), and `InvalidInput` for a path that is too long.
    pub async fn send_to(&self, buf: &[u8], path: impl AsRef<std::path::Path>) -> io::Result<usize> {
        self.send_to_addr(buf, &UnixSocketAddr::from_pathname(path)?).await
    }

    /// Sends `buf` as one message to `address`, such as an abstract one.
    ///
    /// # Errors
    ///
    /// The system's error, `WouldBlock` once a limit of time is over or in non-blocking mode.
    pub async fn send_to_addr(&self, buf: &[u8], address: &UnixSocketAddr) -> io::Result<usize> {
        self.transmit(|socket| socket.send_to_addr(buf, address)).await
    }

    as_std! { std::os::unix::net::UnixDatagram:
        connect(path: impl AsRef<std::path::Path>) -> ();
        connect_addr(address: &UnixSocketAddr) -> ();
        shutdown(how: std::net::Shutdown) -> ();
    }
}

/// Both kinds have the same calls; only the addresses, and the names std gives the calls that take one, differ.
macro_rules! datagram {
    ($socket:ty, $addr:ty, $connect:expr, $send_to:expr, $recv:path, $recv_from:path) => {
        impl Datagram<$socket> {
            /// Receives a message, and the address it came from. Dropping the future loses none.
            ///
            /// # Errors
            ///
            /// As [`recv`](Self::recv).
            pub async fn recv_from(&self, buf: &mut [u8]) -> io::Result<(usize, $addr)> {
                self.receive(|socket| socket.recv_from(buf)).await
            }

            /// Receives a message from the connected peer, or from anybody without one. Dropping the future loses none.
            ///
            /// # Errors
            ///
            /// The system's error, `WouldBlock` once a limit of time is over or in non-blocking mode.
            pub async fn recv(&self, buf: &mut [u8]) -> io::Result<usize> {
                self.receive(|socket| socket.recv(buf)).await
            }

            /// Sends `buf` as one message to the connected peer.
            ///
            /// # Errors
            ///
            /// The system's error, `WouldBlock` once a limit of time is over or in non-blocking mode.
            pub async fn send(&self, buf: &[u8]) -> io::Result<usize> {
                self.transmit(|socket| socket.send(buf)).await
            }
        }

        impl<S: Shape> Datagram<$socket, S> {
            /// Receives a message from the connected peer, or from anybody without one, into the free room of `buf`, behind what it holds. Returns the length of the message. What is
            /// longer than the room is cut, so `reserve` first: a `BytesMut` or a `Vec` without room makes a little.
            ///
            /// The room need not be initialized: into a `BytesMut` nothing is copied.
            ///
            /// # Errors
            ///
            /// The system's error, `WouldBlock` once a limit of time is over or in non-blocking mode. `buf` is as it was then.
            pub async fn recv_buf(&self, buf: &mut impl BufMut) -> io::Result<usize> {
                self.receive(|socket| $recv(socket, buf)).await
            }

            /// As [`recv_buf`](Self::recv_buf), with the sender.
            ///
            /// # Errors
            ///
            /// As [`recv_buf`](Self::recv_buf).
            pub async fn recv_buf_from(&self, buf: &mut impl BufMut) -> io::Result<(usize, $addr)> {
                self.receive(|socket| $recv_from(socket, buf)).await
            }
        }

        impl<S: Shape> GatotkacaDatagramSocket for Datagram<$socket, S> {
            type Addr = $addr;

            fn local_addr(&self) -> io::Result<$addr> {
                self.get_ref().local_addr()
            }

            fn peer_addr(&self) -> io::Result<$addr> {
                self.get_ref().peer_addr()
            }

            async fn connect<'a>(&'a self, addr: &'a $addr) -> io::Result<()> {
                $connect(self.get_ref(), addr)
            }

            async fn send_to<'a>(&'a self, buf: Vec<u8>, addr: &'a $addr) -> (io::Result<usize>, Vec<u8>) {
                (self.transmit(|socket| $send_to(socket, &buf, addr)).await, buf)
            }

            async fn recv_from(&self, mut buf: Vec<u8>) -> (io::Result<(usize, $addr)>, Vec<u8>) {
                (self.receive(|socket| with_spare(&mut buf, |spare| $recv_from(socket, spare))).await, buf)
            }

            async fn send_bytes_to<'a>(&'a self, buf: Bytes, addr: &'a $addr) -> (io::Result<usize>, Bytes) {
                (self.transmit(|socket| $send_to(socket, &buf, addr)).await, buf)
            }

            async fn send_bytes(&self, buf: Bytes) -> (io::Result<usize>, Bytes) {
                (self.transmit(|socket| socket.send(&buf)).await, buf)
            }

            async fn send(&self, buf: Vec<u8>) -> (io::Result<usize>, Vec<u8>) {
                (self.transmit(|socket| socket.send(&buf)).await, buf)
            }

            async fn recv(&self, mut buf: Vec<u8>) -> (io::Result<usize>, Vec<u8>) {
                (self.receive(|socket| with_spare(&mut buf, |spare| $recv(socket, spare))).await, buf)
            }
        }
    };
}

datagram!(
    std::net::UdpSocket,
    SocketAddr,
    |socket: &std::net::UdpSocket, addr: &SocketAddr| socket.connect(addr),
    |socket: &std::net::UdpSocket, buf: &[u8], addr: &SocketAddr| socket.send_to(buf, addr),
    recv_cut,
    recv_from_cut
);
#[cfg(unix)]
datagram!(
    std::os::unix::net::UnixDatagram,
    UnixSocketAddr,
    std::os::unix::net::UnixDatagram::connect_addr,
    std::os::unix::net::UnixDatagram::send_to_addr,
    recv_buf,
    recv_buf_from_unix
);
