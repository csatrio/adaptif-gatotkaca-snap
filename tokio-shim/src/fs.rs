//! Files, for reading: what a request with a file as its body needs. std's calls, on the blocking pool.

#![forbid(unsafe_code)]

use std::fs::Metadata;
use std::io;
use std::path::Path;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll, ready};

use adaptif_gatotkaca_runtime::bytes::BufMut;
use adaptif_gatotkaca_snap_io::read_buf;

use crate::io::{AsyncRead, ReadBuf};
use crate::task::coop::poll_proceed;

/// The most that one call reads, as in tokio.
const MAX_READ: usize = 2 * 1024 * 1024;

/// An open file.
#[derive(Debug)]
pub struct File {
    std: Arc<std::fs::File>,
    state: State,
}

#[derive(Debug)]
enum State {
    /// Bytes read and not handed out yet, from the index on.
    Idle(Vec<u8>, usize),
    /// A read is running, or was when its future was dropped: its bytes go to the next one.
    Reading(adaptif_gatotkaca_snap::JoinHandle<io::Result<Vec<u8>>>),
}

async fn blocking<T: Send + 'static>(work: impl FnOnce() -> io::Result<T> + Send + 'static) -> io::Result<T> {
    crate::current().spawn_blocking(work).await.map_err(io::Error::other)?
}

impl File {
    /// Opens a file to read it.
    ///
    /// # Errors
    ///
    /// The system's error.
    ///
    /// # Panics
    ///
    /// Panics outside a runtime.
    pub async fn open(path: impl AsRef<Path>) -> io::Result<Self> {
        let path = path.as_ref().to_owned();
        blocking(|| std::fs::File::open(path)).await.map(Self::from_std)
    }

    /// Takes over a file of std's.
    pub fn from_std(std: std::fs::File) -> Self {
        Self { std: Arc::new(std), state: State::Idle(Vec::new(), 0) }
    }

    /// Its size, times and permissions.
    ///
    /// # Errors
    ///
    /// The system's error.
    ///
    /// # Panics
    ///
    /// Panics outside a runtime.
    pub async fn metadata(&self) -> io::Result<Metadata> {
        let std = self.std.clone();
        blocking(move || std.metadata()).await
    }
}

impl From<std::fs::File> for File {
    fn from(std: std::fs::File) -> Self {
        Self::from_std(std)
    }
}

impl AsyncRead for File {
    fn poll_read(self: Pin<&mut Self>, cx: &mut Context<'_>, buf: &mut ReadBuf<'_>) -> Poll<io::Result<()>> {
        let this = self.get_mut();
        let coop = ready!(poll_proceed(cx));
        let mut finished = false;
        loop {
            match &mut this.state {
                State::Idle(bytes, from) => {
                    let left = &bytes[*from..];
                    // After a read that found nothing the file has ended.
                    if !left.is_empty() || finished || buf.remaining() == 0 {
                        let count = left.len().min(buf.remaining());
                        buf.put_slice(&left[..count]);
                        *from += count;
                        coop.made_progress();
                        return Poll::Ready(Ok(()));
                    }
                    let mut bytes = std::mem::take(bytes);
                    let (std, size) = (this.std.clone(), buf.remaining().min(MAX_READ));
                    this.state = State::Reading(crate::current().spawn_blocking(move || {
                        bytes.clear();
                        bytes.reserve(size);
                        loop {
                            // It may have more room, from a longer read before.
                            match read_buf(&std, &mut (&mut bytes).limit(size)) {
                                Err(error) if error.kind() == io::ErrorKind::Interrupted => {}
                                result => break result.map(|_| bytes),
                            }
                        }
                    }));
                }
                State::Reading(read) => {
                    let result = ready!(Pin::new(read).poll(cx)).map_err(io::Error::other).flatten();
                    this.state = State::Idle(Vec::new(), 0);
                    match result {
                        Ok(bytes) => this.state = State::Idle(bytes, 0),
                        Err(error) => {
                            coop.made_progress();
                            return Poll::Ready(Err(error));
                        }
                    }
                    finished = true;
                }
            }
        }
    }
}
