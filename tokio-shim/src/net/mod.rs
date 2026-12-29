//! Sockets with tokio's names. What they do is snap's, which follows smol (`PARITY.md`, R1 to R8 and N1 to N14): an operation is tried first,
//! and waits only when the system says that it would block.

#![forbid(unsafe_code)]

mod addr;
mod tcp;
mod udp;
#[cfg(unix)]
pub mod unix;
#[cfg(windows)]
pub mod windows;

pub use addr::{ToSocketAddrs, lookup_host};
pub use tcp::{TcpListener, TcpSocket, TcpStream};
pub use udp::UdpSocket;
#[cfg(unix)]
pub use unix::{UnixListener, UnixStream};

/// `AsyncRead` and `AsyncWrite` of a stream that wraps one of snap's.
macro_rules! stream_io {
    ($name:ty) => {
        impl crate::io::AsyncRead for $name {
            fn poll_read(
                mut self: std::pin::Pin<&mut Self>,
                cx: &mut std::task::Context<'_>,
                buf: &mut crate::io::ReadBuf<'_>,
            ) -> std::task::Poll<std::io::Result<()>> {
                // Into memory that need not be initialized. tokio's `ReadBuf` is a `BufMut` only with this feature.
                #[cfg(feature = "io-util")]
                std::task::ready!(self.0.poll_read_buf(cx, buf))?;
                #[cfg(not(feature = "io-util"))]
                {
                    use adaptif_gatotkaca_runtime::net::GatotkacaAsyncRead;
                    let read = std::task::ready!(std::pin::Pin::new(&mut self.0).poll_read(cx, buf.initialize_unfilled()))?;
                    buf.advance(read);
                }
                std::task::Poll::Ready(Ok(()))
            }
        }

        impl crate::io::AsyncWrite for $name {
            fn poll_write(
                mut self: std::pin::Pin<&mut Self>,
                cx: &mut std::task::Context<'_>,
                buf: &[u8],
            ) -> std::task::Poll<std::io::Result<usize>> {
                use adaptif_gatotkaca_runtime::net::GatotkacaAsyncWrite;
                std::pin::Pin::new(&mut self.0).poll_write(cx, buf)
            }

            fn poll_write_vectored(
                mut self: std::pin::Pin<&mut Self>,
                cx: &mut std::task::Context<'_>,
                bufs: &[std::io::IoSlice<'_>],
            ) -> std::task::Poll<std::io::Result<usize>> {
                use adaptif_gatotkaca_runtime::net::GatotkacaAsyncWrite;
                std::pin::Pin::new(&mut self.0).poll_write_vectored(cx, bufs)
            }

            fn is_write_vectored(&self) -> bool {
                true
            }

            fn poll_flush(mut self: std::pin::Pin<&mut Self>, cx: &mut std::task::Context<'_>) -> std::task::Poll<std::io::Result<()>> {
                use adaptif_gatotkaca_runtime::net::GatotkacaAsyncWrite;
                std::pin::Pin::new(&mut self.0).poll_flush(cx)
            }

            fn poll_shutdown(mut self: std::pin::Pin<&mut Self>, cx: &mut std::task::Context<'_>) -> std::task::Poll<std::io::Result<()>> {
                use adaptif_gatotkaca_runtime::net::GatotkacaAsyncWrite;
                std::pin::Pin::new(&mut self.0).poll_shutdown(cx)
            }
        }
    };
}
use stream_io;
