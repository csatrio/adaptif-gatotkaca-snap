//! Snap's sockets. What they do follows smol (`PARITY.md`, R1 to R8 and N1 to N14): an operation is tried first, and waits only when the system
//! says that it would block.

#![forbid(unsafe_code)]

use std::io::{self, IoSlice};
use std::net::SocketAddr;
use std::pin::Pin;
use std::task::{Context, Poll, ready};

use adaptif_gatotkaca_runtime::net::{GatotkacaAsyncWrite, GatotkacaNet};
use adaptif_gatotkaca_snap::contracts::socket::SocketOptions;
use adaptif_gatotkaca_snap::{SnapNet, net};
use adaptif_gatotkaca_snap_io::{ApplyOptions, Async, Ready, bind_tcp};
use adaptif_gatotkaca_tokio_shim::backend::{Direction, NetImpl, TcpListenerImpl, TcpOption, TcpStreamImpl, UdpSocketImpl};
use adaptif_gatotkaca_tokio_shim::io::{AsyncRead, AsyncWrite, ReadBuf};

use crate::Backend;

/// `AsyncRead` and `AsyncWrite` of a stream that wraps one of snap's.
macro_rules! stream_io {
    ($name:ty) => {
        impl AsyncRead for $name {
            fn poll_read(mut self: Pin<&mut Self>, cx: &mut Context<'_>, buf: &mut ReadBuf<'_>) -> Poll<io::Result<()>> {
                // Into memory that need not be initialized. tokio's `ReadBuf` is a `BufMut` only with this feature.
                #[cfg(feature = "io-util")]
                ready!(self.0.poll_read_buf(cx, buf))?;
                #[cfg(not(feature = "io-util"))]
                {
                    use adaptif_gatotkaca_runtime::net::GatotkacaAsyncRead;
                    let read = ready!(Pin::new(&mut self.0).poll_read(cx, buf.initialize_unfilled()))?;
                    buf.advance(read);
                }
                Poll::Ready(Ok(()))
            }
        }

        impl AsyncWrite for $name {
            fn poll_write(mut self: Pin<&mut Self>, cx: &mut Context<'_>, buf: &[u8]) -> Poll<io::Result<usize>> {
                Pin::new(&mut self.0).poll_write(cx, buf)
            }

            fn poll_write_vectored(mut self: Pin<&mut Self>, cx: &mut Context<'_>, bufs: &[IoSlice<'_>]) -> Poll<io::Result<usize>> {
                Pin::new(&mut self.0).poll_write_vectored(cx, bufs)
            }

            fn is_write_vectored(&self) -> bool {
                true
            }

            fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
                Pin::new(&mut self.0).poll_flush(cx)
            }

            fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
                Pin::new(&mut self.0).poll_shutdown(cx)
            }
        }
    };
}

/// The descriptor of a socket of snap's, or its handle on Windows.
macro_rules! system {
    ($name:ident) => {
        #[cfg(unix)]
        impl std::os::fd::AsFd for $name {
            fn as_fd(&self) -> std::os::fd::BorrowedFd<'_> {
                self.0.as_fd()
            }
        }

        #[cfg(windows)]
        impl std::os::windows::io::AsSocket for $name {
            fn as_socket(&self) -> std::os::windows::io::BorrowedSocket<'_> {
                self.0.as_socket()
            }
        }
    };
}

impl Backend {
    fn listen(&self, addr: SocketAddr, options: SocketOptions, reuse_port: bool, backlog: u32) -> io::Result<Listener> {
        let options = if reuse_port { options.reuse_port(true) } else { options };
        bind_tcp(self.0.reactor(), addr, &options, Some(backlog)).map(|listener| Listener(listener.into()))
    }
}

impl NetImpl for Backend {
    type TcpStream = Tcp;
    type TcpListener = Listener;
    type UdpSocket = Udp;
    #[cfg(unix)]
    type UnixStream = unix::Unix;
    #[cfg(unix)]
    type UnixListener = unix::Listener;

    async fn connect_tcp(&self, addr: SocketAddr) -> io::Result<Tcp> {
        SnapNet::new(&self.0).connect_tcp(addr).await.map(|stream| Tcp(stream.into()))
    }

    fn open_tcp(v4: bool) -> io::Result<std::net::TcpStream> {
        let family = if v4 { SocketAddr::from(([0; 4], 0)) } else { SocketAddr::from(([0; 16], 0)) };
        adaptif_gatotkaca_snap_io::open_tcp(family, &SocketOptions::new())
    }

    async fn connect_tcp_socket(&self, socket: std::net::TcpStream, addr: SocketAddr) -> io::Result<Tcp> {
        Async::connect_socket(self.0.reactor(), socket, addr).await.map(|stream| Tcp(net::Stream::new(stream)))
    }

    fn tcp_from_std(&self, stream: std::net::TcpStream) -> io::Result<Tcp> {
        Async::new(self.0.reactor(), stream).map(|stream| Tcp(net::Stream::new(stream)))
    }

    fn listen_tcp(&self, addr: SocketAddr, reuse_port: bool, backlog: u32) -> io::Result<Listener> {
        self.listen(addr, SocketOptions::new(), reuse_port, backlog)
    }

    fn listen_tcp_nodelay(&self, addr: SocketAddr, reuse_port: bool, backlog: u32) -> io::Result<Listener> {
        self.listen(addr, SocketOptions::new().tcp_nodelay(true), reuse_port, backlog)
    }

    fn set_tcp_option(socket: &std::net::TcpStream, option: TcpOption) -> io::Result<()> {
        let options = SocketOptions::new();
        let options = match option {
            TcpOption::ReuseAddress(on) => options.reuse_address(on),
            TcpOption::SendBufferSize(size) => options.send_buffer_size(size),
            TcpOption::RecvBufferSize(size) => options.recv_buffer_size(size),
            _ => return Err(io::ErrorKind::Unsupported.into()),
        };
        Ok(options.apply(socket)?)
    }

    fn udp_from_std(&self, socket: std::net::UdpSocket) -> io::Result<Udp> {
        Async::new(self.0.reactor(), socket).map(Udp)
    }

    #[cfg(unix)]
    async fn connect_unix(&self, addr: &std::os::unix::net::SocketAddr) -> io::Result<unix::Unix> {
        SnapNet::new(&self.0).connect_unix(addr).await.map(|stream| unix::Unix(stream.into()))
    }

    #[cfg(unix)]
    fn unix_pair(&self) -> io::Result<(unix::Unix, unix::Unix)> {
        SnapNet::new(&self.0).unix_stream_pair().map(|(left, right)| (unix::Unix(left.into()), unix::Unix(right.into())))
    }

    #[cfg(unix)]
    fn unix_listener_from_std(&self, listener: std::os::unix::net::UnixListener) -> io::Result<unix::Listener> {
        Async::new(self.0.reactor(), listener).map(|listener| unix::Listener(listener.into()))
    }
}

/// A TCP connection of snap's.
#[derive(Debug)]
pub struct Tcp(net::TcpStream);

stream_io!(Tcp);
system!(Tcp);
system!(Listener);

impl TcpStreamImpl for Tcp {
    fn into_std(self) -> io::Result<std::net::TcpStream> {
        self.0.into_socket()
    }

    fn local_addr(&self) -> io::Result<SocketAddr> {
        self.0.local_addr()
    }

    fn peer_addr(&self) -> io::Result<SocketAddr> {
        self.0.peer_addr()
    }

    fn nodelay(&self) -> io::Result<bool> {
        self.0.nodelay()
    }

    fn set_nodelay(&self, nodelay: bool) -> io::Result<()> {
        self.0.set_nodelay(nodelay)
    }
}

/// A listener of snap's.
#[derive(Debug)]
pub struct Listener(net::TcpListener);

impl TcpListenerImpl for Listener {
    type Stream = Tcp;

    async fn accept(&self) -> io::Result<(Tcp, SocketAddr)> {
        self.0.accept().await.map(|(stream, peer)| (Tcp(stream), peer))
    }

    fn poll_accept(&self, cx: &mut Context<'_>) -> Poll<io::Result<(Tcp, SocketAddr)>> {
        self.0.poll_accept(cx).map_ok(|(stream, peer)| (Tcp(stream), peer))
    }

    fn local_addr(&self) -> io::Result<SocketAddr> {
        self.0.local_addr()
    }

    fn ttl(&self) -> io::Result<u32> {
        self.0.ttl()
    }

    fn set_ttl(&self, ttl: u32) -> io::Result<()> {
        self.0.set_ttl(ttl)
    }
}

/// A UDP socket on snap's reactor.
#[derive(Debug)]
pub struct Udp(Async<std::net::UdpSocket>);

impl UdpSocketImpl for Udp {
    type Waiting = Option<Ready>;

    fn get_ref(&self) -> &std::net::UdpSocket {
        self.0.get_ref()
    }

    fn poll_readable(&self, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        self.0.poll_readable(cx)
    }

    fn poll_writable(&self, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        self.0.poll_writable(cx)
    }

    async fn writable(&self) -> io::Result<()> {
        self.0.writable().await
    }

    fn poll_op<R>(
        &self,
        direction: Direction,
        waiting: &mut Option<Ready>,
        cx: &mut Context<'_>,
        op: impl FnMut(&std::net::UdpSocket) -> io::Result<R>,
    ) -> Poll<io::Result<R>> {
        match direction {
            Direction::Read => self.0.poll_read_with(waiting, cx, op),
            Direction::Write => self.0.poll_write_with(waiting, cx, op),
        }
    }

    #[cfg(feature = "io-util")]
    fn recv_buf(socket: &std::net::UdpSocket, buf: &mut impl adaptif_gatotkaca_runtime::bytes::BufMut) -> io::Result<usize> {
        adaptif_gatotkaca_snap_io::recv_buf(socket, buf)
    }

    #[cfg(feature = "io-util")]
    fn recv_buf_from(
        socket: &std::net::UdpSocket,
        buf: &mut impl adaptif_gatotkaca_runtime::bytes::BufMut,
    ) -> io::Result<(usize, SocketAddr)> {
        adaptif_gatotkaca_snap_io::recv_buf_from(socket, buf)
    }
}

#[cfg(unix)]
mod unix {
    use std::os::unix::net::SocketAddr;

    use adaptif_gatotkaca_runtime::net::GatotkacaUnixStream;
    use adaptif_gatotkaca_tokio_shim::backend::{Credentials, UnixListenerImpl, UnixStreamImpl};

    use super::{AsyncRead, AsyncWrite, Context, GatotkacaAsyncWrite, IoSlice, Pin, Poll, ReadBuf, io, net, ready};

    /// A Unix-domain connection of snap's.
    #[derive(Debug)]
    pub struct Unix(pub(super) net::UnixStream);

    stream_io!(Unix);
    system!(Unix);
    system!(Listener);

    impl UnixStreamImpl for Unix {
        fn local_addr(&self) -> io::Result<SocketAddr> {
            self.0.local_addr()
        }

        fn peer_addr(&self) -> io::Result<SocketAddr> {
            self.0.peer_addr()
        }

        fn peer_cred(&self) -> io::Result<Credentials> {
            self.0.peer_cred().map(|peer| Credentials { uid: peer.uid, gid: peer.gid, pid: peer.pid })
        }
    }

    /// A Unix-domain listener of snap's.
    #[derive(Debug)]
    pub struct Listener(pub(super) net::UnixListener);

    impl UnixListenerImpl for Listener {
        type Stream = Unix;

        async fn accept(&self) -> io::Result<(Unix, SocketAddr)> {
            self.0.accept().await.map(|(stream, peer)| (Unix(stream), peer))
        }

        fn poll_accept(&self, cx: &mut Context<'_>) -> Poll<io::Result<(Unix, SocketAddr)>> {
            self.0.poll_accept(cx).map_ok(|(stream, peer)| (Unix(stream), peer))
        }

        fn local_addr(&self) -> io::Result<SocketAddr> {
            self.0.local_addr()
        }
    }
}
