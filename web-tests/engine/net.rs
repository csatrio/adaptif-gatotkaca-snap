//! `SnapNet`, and TLS on top of its streams. Snap has no TLS (`accept_tls` cannot be called there), so this is what an application
//! would write: `tokio-rustls` on snap's own TCP stream.

use std::io::{self, IoSlice};
use std::net::SocketAddr;
use std::pin::Pin;
use std::task::{Context, Poll, ready};

use adaptif_gatotkaca_runtime::net::{
    GatotkacaAsyncRead, GatotkacaAsyncWrite, GatotkacaNet, GatotkacaStream, GatotkacaStreamRead, GatotkacaStreamWrite, ListenOptions,
    TlsAcceptError, UnixSocketAddr,
};
use adaptif_gatotkaca_snap::fs::File;
use adaptif_gatotkaca_snap::SnapNet;
use tokio::io::{AsyncRead, AsyncWrite, ReadBuf, ReadHalf, WriteHalf};

use super::Handle;

/// Snap's networking.
#[derive(Clone)]
pub(crate) struct Net(SnapNet);

impl Net {
    pub(crate) fn new(handle: &Handle) -> Self {
        Self(SnapNet::new(&handle.0))
    }
}

impl GatotkacaNet for Net {
    type File = File;
    type TcpListener = <SnapNet as GatotkacaNet>::TcpListener;
    type TcpStream = <SnapNet as GatotkacaNet>::TcpStream;
    type UdpSocket = <SnapNet as GatotkacaNet>::UdpSocket;
    type UnixListener = <SnapNet as GatotkacaNet>::UnixListener;
    type UnixStream = <SnapNet as GatotkacaNet>::UnixStream;
    type UnixDatagram = <SnapNet as GatotkacaNet>::UnixDatagram;
    type TlsAcceptor = TlsAcceptor;
    type TlsStream = TlsStream;

    async fn bind_tcp(&self, addr: SocketAddr, options: ListenOptions) -> io::Result<Self::TcpListener> {
        self.0.bind_tcp(addr, options).await
    }

    async fn connect_tcp(&self, addr: SocketAddr) -> io::Result<Self::TcpStream> {
        self.0.connect_tcp(addr).await
    }

    async fn bind_udp(&self, addr: SocketAddr) -> io::Result<Self::UdpSocket> {
        self.0.bind_udp(addr).await
    }

    async fn resolve(&self, host: &str, port: u16) -> io::Result<Vec<SocketAddr>> {
        self.0.resolve(host, port).await
    }

    async fn bind_unix(&self, addr: &UnixSocketAddr) -> io::Result<Self::UnixListener> {
        self.0.bind_unix(addr).await
    }

    async fn connect_unix(&self, addr: &UnixSocketAddr) -> io::Result<Self::UnixStream> {
        self.0.connect_unix(addr).await
    }

    fn unix_stream_pair(&self) -> io::Result<(Self::UnixStream, Self::UnixStream)> {
        self.0.unix_stream_pair()
    }

    async fn bind_unix_datagram(&self, addr: &UnixSocketAddr) -> io::Result<Self::UnixDatagram> {
        self.0.bind_unix_datagram(addr).await
    }

    fn unbound_unix_datagram(&self) -> io::Result<Self::UnixDatagram> {
        self.0.unbound_unix_datagram()
    }

    fn unix_datagram_pair(&self) -> io::Result<(Self::UnixDatagram, Self::UnixDatagram)> {
        self.0.unix_datagram_pair()
    }

    async fn accept_tls(&self, acceptor: &TlsAcceptor, stream: Self::TcpStream) -> Result<TlsStream, TlsAcceptError<Self::TcpStream>> {
        // The handshake takes the socket, so a failure does not give it back.
        acceptor.0.accept(Tcp(stream)).await.map(Tls).map_err(|error| TlsAcceptError { error, stream: None })
    }
}

/// The TLS set-up of a server: `tokio_rustls::TlsAcceptor::from(config).into()`.
#[derive(Clone)]
pub(crate) struct TlsAcceptor(tokio_rustls::TlsAcceptor);

impl From<tokio_rustls::TlsAcceptor> for TlsAcceptor {
    fn from(acceptor: tokio_rustls::TlsAcceptor) -> Self {
        Self(acceptor)
    }
}

/// Snap's stream under the traits of tokio, for `tokio-rustls` alone.
pub(crate) struct Tcp(<SnapNet as GatotkacaNet>::TcpStream);

impl AsyncRead for Tcp {
    fn poll_read(mut self: Pin<&mut Self>, cx: &mut Context<'_>, buf: &mut ReadBuf<'_>) -> Poll<io::Result<()>> {
        let read = ready!(Pin::new(&mut self.0).poll_read(cx, buf.initialize_unfilled()))?;
        buf.advance(read);
        Poll::Ready(Ok(()))
    }
}

impl AsyncWrite for Tcp {
    fn poll_write(mut self: Pin<&mut Self>, cx: &mut Context<'_>, buf: &[u8]) -> Poll<io::Result<usize>> {
        Pin::new(&mut self.0).poll_write(cx, buf)
    }

    fn poll_write_vectored(mut self: Pin<&mut Self>, cx: &mut Context<'_>, bufs: &[IoSlice<'_>]) -> Poll<io::Result<usize>> {
        Pin::new(&mut self.0).poll_write_vectored(cx, bufs)
    }

    fn is_write_vectored(&self) -> bool {
        self.0.is_write_vectored()
    }

    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.0).poll_flush(cx)
    }

    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.0).poll_shutdown(cx)
    }
}

pub(crate) type TlsStream = Tls<tokio_rustls::server::TlsStream<Tcp>>;

/// An encrypted stream, or one half of it, under the traits of the facade.
pub(crate) struct Tls<S>(S);

impl<S> Tls<S> {
    /// The stream of `tokio-rustls`, for what the handshake agreed on.
    pub(crate) fn get_ref(&self) -> &S {
        &self.0
    }
}

impl<S: AsyncRead + Unpin> GatotkacaAsyncRead for Tls<S> {
    fn poll_read(mut self: Pin<&mut Self>, cx: &mut Context<'_>, buf: &mut [u8]) -> Poll<io::Result<usize>> {
        let mut read = ReadBuf::new(buf);
        ready!(Pin::new(&mut self.0).poll_read(cx, &mut read))?;
        Poll::Ready(Ok(read.filled().len()))
    }
}

impl<S: AsyncWrite + Unpin> GatotkacaAsyncWrite for Tls<S> {
    fn poll_write(mut self: Pin<&mut Self>, cx: &mut Context<'_>, buf: &[u8]) -> Poll<io::Result<usize>> {
        Pin::new(&mut self.0).poll_write(cx, buf)
    }

    fn poll_write_vectored(mut self: Pin<&mut Self>, cx: &mut Context<'_>, bufs: &[IoSlice<'_>]) -> Poll<io::Result<usize>> {
        Pin::new(&mut self.0).poll_write_vectored(cx, bufs)
    }

    fn is_write_vectored(&self) -> bool {
        self.0.is_write_vectored()
    }

    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.0).poll_flush(cx)
    }

    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.0).poll_shutdown(cx)
    }
}

impl<S: AsyncRead + Send + Sync + Unpin + 'static> GatotkacaStreamRead for Tls<S> {}

impl<S: AsyncWrite + Send + Sync + Unpin + 'static> GatotkacaStreamWrite for Tls<S> {
    type File = File;
}

impl<S: AsyncRead + AsyncWrite + Send + Sync + Unpin + 'static> GatotkacaStream for Tls<S> {
    type ReadHalf = Tls<ReadHalf<S>>;
    type WriteHalf = Tls<WriteHalf<S>>;

    fn into_split(self) -> (Self::ReadHalf, Self::WriteHalf) {
        let (read, write) = tokio::io::split(self.0);
        (Tls(read), Tls(write))
    }
}
