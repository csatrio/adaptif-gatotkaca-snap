//! The filesystem: `std::fs` on the blocking pool. Adapted from the reference implementation in the tests of `adaptif-gatotkaca-runtime`.

use std::collections::VecDeque;
use std::ffi::OsString;
use std::fs::{FileTimes, FileType, Metadata, Permissions, TryLockError};
use std::future::Future;
use std::io::{self, Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};

use adaptif_gatotkaca_runtime::bytes::Bytes;
use adaptif_gatotkaca_runtime::fs::{GatotkacaDirEntry, GatotkacaFile, GatotkacaFs, GatotkacaReadDir, OpenOptions};

use crate::handle::SnapHandle;
use crate::sync::lock;

/// Runs `work` on the blocking pool when first polled. A panic in it goes on in the caller. An error means that the runtime is shut down.
fn run<T, F>(handle: &SnapHandle, work: F) -> impl Future<Output = io::Result<T>> + Send + 'static
where
    F: FnOnce() -> T + Send + 'static,
    T: Send + 'static,
{
    let handle = handle.clone();
    async move {
        match handle.spawn_blocking(work).await {
            Ok(output) => Ok(output),
            Err(error) => match error.try_into_panic() {
                Ok(payload) => std::panic::resume_unwind(payload),
                Err(cancelled) => Err(io::Error::other(cancelled)),
            },
        }
    }
}

/// `std::fs` on the blocking pool of a runtime.
#[derive(Debug, Clone)]
pub struct SnapFs(SnapHandle);

impl SnapFs {
    /// A filesystem whose calls run on the blocking pool of `handle`'s runtime.
    pub fn new(handle: &SnapHandle) -> Self {
        Self(handle.clone())
    }

    fn call<T: Send + 'static>(
        &self,
        op: impl FnOnce() -> io::Result<T> + Send + 'static,
    ) -> impl Future<Output = io::Result<T>> + Send + 'static {
        let run = run(&self.0, op);
        async move { run.await? }
    }
}

fn owned(path: impl AsRef<Path>) -> PathBuf {
    path.as_ref().to_owned()
}

impl GatotkacaFs for SnapFs {
    type File = File;
    type Metadata = Metadata;
    type ReadDir = ReadDir;
    type DirEntry = DirEntry;

    fn open_with(&self, path: impl AsRef<Path>, options: OpenOptions) -> impl Future<Output = io::Result<File>> + Send {
        let path = owned(path);
        let handle = self.0.clone();
        let open = self.call(move || options.to_std().open(path));
        async move { Ok(File { file: Arc::new(open.await?), handle }) }
    }

    fn read(&self, path: impl AsRef<Path>) -> impl Future<Output = io::Result<Vec<u8>>> + Send {
        let path = owned(path);
        self.call(move || std::fs::read(path))
    }

    fn read_to_string(&self, path: impl AsRef<Path>) -> impl Future<Output = io::Result<String>> + Send {
        let path = owned(path);
        self.call(move || std::fs::read_to_string(path))
    }

    fn write(&self, path: impl AsRef<Path>, contents: impl Into<Bytes>) -> impl Future<Output = io::Result<()>> + Send {
        let (path, contents) = (owned(path), contents.into());
        self.call(move || std::fs::write(path, contents))
    }

    fn copy(&self, from: impl AsRef<Path>, to: impl AsRef<Path>) -> impl Future<Output = io::Result<u64>> + Send {
        let (from, to) = (owned(from), owned(to));
        self.call(move || std::fs::copy(from, to))
    }

    fn rename(&self, from: impl AsRef<Path>, to: impl AsRef<Path>) -> impl Future<Output = io::Result<()>> + Send {
        let (from, to) = (owned(from), owned(to));
        self.call(move || std::fs::rename(from, to))
    }

    fn hard_link(&self, original: impl AsRef<Path>, link: impl AsRef<Path>) -> impl Future<Output = io::Result<()>> + Send {
        let (original, link) = (owned(original), owned(link));
        self.call(move || std::fs::hard_link(original, link))
    }

    fn remove_file(&self, path: impl AsRef<Path>) -> impl Future<Output = io::Result<()>> + Send {
        let path = owned(path);
        self.call(move || std::fs::remove_file(path))
    }

    fn create_dir(&self, path: impl AsRef<Path>) -> impl Future<Output = io::Result<()>> + Send {
        let path = owned(path);
        self.call(move || std::fs::create_dir(path))
    }

    fn create_dir_all(&self, path: impl AsRef<Path>) -> impl Future<Output = io::Result<()>> + Send {
        let path = owned(path);
        self.call(move || std::fs::create_dir_all(path))
    }

    fn remove_dir(&self, path: impl AsRef<Path>) -> impl Future<Output = io::Result<()>> + Send {
        let path = owned(path);
        self.call(move || std::fs::remove_dir(path))
    }

    fn remove_dir_all(&self, path: impl AsRef<Path>) -> impl Future<Output = io::Result<()>> + Send {
        let path = owned(path);
        self.call(move || std::fs::remove_dir_all(path))
    }

    fn read_dir(&self, path: impl AsRef<Path>) -> impl Future<Output = io::Result<ReadDir>> + Send {
        let path = owned(path);
        let handle = self.0.clone();
        let open = self.call(move || std::fs::read_dir(path));
        async move {
            let state = ListState { entries: open.await?, ready: VecDeque::new() };
            Ok(ReadDir { state: Arc::new(Mutex::new(state)), handle })
        }
    }

    fn metadata(&self, path: impl AsRef<Path>) -> impl Future<Output = io::Result<Metadata>> + Send {
        let path = owned(path);
        self.call(move || std::fs::metadata(path))
    }

    fn symlink_metadata(&self, path: impl AsRef<Path>) -> impl Future<Output = io::Result<Metadata>> + Send {
        let path = owned(path);
        self.call(move || std::fs::symlink_metadata(path))
    }

    fn set_permissions(&self, path: impl AsRef<Path>, permissions: Permissions) -> impl Future<Output = io::Result<()>> + Send {
        let path = owned(path);
        self.call(move || std::fs::set_permissions(path, permissions))
    }

    fn canonicalize(&self, path: impl AsRef<Path>) -> impl Future<Output = io::Result<PathBuf>> + Send {
        let path = owned(path);
        self.call(move || std::fs::canonicalize(path))
    }

    fn read_link(&self, path: impl AsRef<Path>) -> impl Future<Output = io::Result<PathBuf>> + Send {
        let path = owned(path);
        self.call(move || std::fs::read_link(path))
    }

    fn exists(&self, path: impl AsRef<Path>) -> impl Future<Output = io::Result<bool>> + Send {
        let path = owned(path);
        self.call(move || std::fs::exists(path))
    }
}

/// An open file. The calls in flight share it, so a cancelled call can finish on its own.
#[derive(Debug)]
pub struct File {
    file: Arc<std::fs::File>,
    handle: SnapHandle,
}

impl File {
    /// Runs `op` on the file.
    fn call<T: Send + 'static>(
        &self,
        op: impl FnOnce(&std::fs::File) -> io::Result<T> + Send + 'static,
    ) -> impl Future<Output = io::Result<T>> + Send + 'static {
        let file = self.file.clone();
        let run = run(&self.handle, move || op(&file));
        async move { run.await? }
    }

    /// Runs `op` on the file and an owned buffer, handing the buffer back. If the call cannot run, the buffer is lost.
    fn with_buf<T: Send + 'static>(
        &self,
        mut buf: Vec<u8>,
        op: impl FnOnce(&std::fs::File, &mut Vec<u8>) -> io::Result<T> + Send + 'static,
    ) -> impl Future<Output = (io::Result<T>, Vec<u8>)> + Send + 'static {
        let file = self.file.clone();
        let run = run(&self.handle, move || (op(&file, &mut buf), buf));
        async move { run.await.unwrap_or_else(|error| (Err(error), Vec::new())) }
    }

    fn try_lock_with(
        &self,
        op: impl FnOnce(&std::fs::File) -> Result<(), TryLockError> + Send + 'static,
    ) -> impl Future<Output = Result<(), TryLockError>> + Send + 'static {
        let file = self.file.clone();
        let run = run(&self.handle, move || op(&file));
        async move { run.await.map_err(TryLockError::Error)? }
    }
}

/// Reads into `buf`'s spare capacity, after its contents. Zeroes the spare first: std has no safe call that reads into memory that
/// was never written.
fn read_spare(buf: &mut Vec<u8>, read: impl FnOnce(&mut [u8]) -> io::Result<usize>) -> io::Result<usize> {
    let start = buf.len();
    buf.resize(buf.capacity(), 0);
    let result = read(&mut buf[start..]);
    buf.truncate(start + result.as_ref().copied().unwrap_or(0));
    result
}

/// Fills `buf`'s spare capacity. On error the length goes back to where it was.
fn fill_spare(buf: &mut Vec<u8>, fill: impl FnOnce(&mut [u8]) -> io::Result<()>) -> io::Result<()> {
    let start = buf.len();
    buf.resize(buf.capacity(), 0);
    let result = fill(&mut buf[start..]);
    if result.is_err() {
        buf.truncate(start);
    }
    result
}

#[cfg(unix)]
fn pread(file: &std::fs::File, buf: &mut [u8], offset: u64) -> io::Result<usize> {
    std::os::unix::fs::FileExt::read_at(file, buf, offset)
}

#[cfg(windows)]
fn pread(file: &std::fs::File, buf: &mut [u8], offset: u64) -> io::Result<usize> {
    std::os::windows::fs::FileExt::seek_read(file, buf, offset)
}

#[cfg(unix)]
fn pwrite(file: &std::fs::File, buf: &[u8], offset: u64) -> io::Result<usize> {
    std::os::unix::fs::FileExt::write_at(file, buf, offset)
}

#[cfg(windows)]
fn pwrite(file: &std::fs::File, buf: &[u8], offset: u64) -> io::Result<usize> {
    std::os::windows::fs::FileExt::seek_write(file, buf, offset)
}

fn pread_exact(file: &std::fs::File, mut buf: &mut [u8], mut offset: u64) -> io::Result<()> {
    while !buf.is_empty() {
        match pread(file, buf, offset) {
            Ok(0) => return Err(io::Error::new(io::ErrorKind::UnexpectedEof, "failed to fill whole buffer")),
            Ok(read) => {
                buf = &mut std::mem::take(&mut buf)[read..];
                offset += read as u64;
            }
            Err(error) if error.kind() == io::ErrorKind::Interrupted => {}
            Err(error) => return Err(error),
        }
    }
    Ok(())
}

fn pwrite_all(file: &std::fs::File, mut buf: &[u8], mut offset: u64) -> io::Result<()> {
    while !buf.is_empty() {
        match pwrite(file, buf, offset) {
            Ok(0) => return Err(io::Error::new(io::ErrorKind::WriteZero, "failed to write whole buffer")),
            Ok(written) => {
                buf = &buf[written..];
                offset += written as u64;
            }
            Err(error) if error.kind() == io::ErrorKind::Interrupted => {}
            Err(error) => return Err(error),
        }
    }
    Ok(())
}

// Cursor calls use std's `Read`, `Write` and `Seek` for `&File`, so the OS keeps the cursor. `read_bytes_at` keeps the
// default (read into a `Vec`, then convert): std has no registered buffers to read into.
impl GatotkacaFile for File {
    type Metadata = Metadata;

    fn write_bytes_at(&self, buf: Bytes, offset: u64) -> impl Future<Output = (io::Result<()>, Bytes)> + Send {
        // Writes from the shared buffer itself, with no copy into a `Vec`: a clone goes to the call, the original comes back.
        let data = buf.clone();
        let call = self.call(move |file| pwrite_all(file, &data, offset));
        async move { (call.await, buf) }
    }

    fn read_at(&self, buf: Vec<u8>, offset: u64) -> impl Future<Output = (io::Result<usize>, Vec<u8>)> + Send {
        self.with_buf(buf, move |file, buf| read_spare(buf, |spare| pread(file, spare, offset)))
    }

    fn read_exact_at(&self, buf: Vec<u8>, offset: u64) -> impl Future<Output = (io::Result<()>, Vec<u8>)> + Send {
        self.with_buf(buf, move |file, buf| fill_spare(buf, |spare| pread_exact(file, spare, offset)))
    }

    fn write_at(&self, buf: Vec<u8>, offset: u64) -> impl Future<Output = (io::Result<usize>, Vec<u8>)> + Send {
        self.with_buf(buf, move |file, buf| pwrite(file, buf, offset))
    }

    fn write_all_at(&self, buf: Vec<u8>, offset: u64) -> impl Future<Output = (io::Result<()>, Vec<u8>)> + Send {
        self.with_buf(buf, move |file, buf| pwrite_all(file, buf, offset))
    }

    fn read(&mut self, buf: Vec<u8>) -> impl Future<Output = (io::Result<usize>, Vec<u8>)> + Send {
        self.with_buf(buf, |mut file, buf| read_spare(buf, |spare| file.read(spare)))
    }

    fn read_exact(&mut self, buf: Vec<u8>) -> impl Future<Output = (io::Result<()>, Vec<u8>)> + Send {
        self.with_buf(buf, |mut file, buf| fill_spare(buf, |spare| file.read_exact(spare)))
    }

    fn read_to_end(&mut self, buf: Vec<u8>) -> impl Future<Output = (io::Result<usize>, Vec<u8>)> + Send {
        self.with_buf(buf, |mut file, buf| file.read_to_end(buf))
    }

    fn write(&mut self, buf: Vec<u8>) -> impl Future<Output = (io::Result<usize>, Vec<u8>)> + Send {
        self.with_buf(buf, |mut file, buf| file.write(buf))
    }

    fn write_all(&mut self, buf: Vec<u8>) -> impl Future<Output = (io::Result<()>, Vec<u8>)> + Send {
        self.with_buf(buf, |mut file, buf| file.write_all(buf))
    }

    fn flush(&mut self) -> impl Future<Output = io::Result<()>> + Send {
        self.call(|mut file| file.flush())
    }

    fn seek(&mut self, position: SeekFrom) -> impl Future<Output = io::Result<u64>> + Send {
        self.call(move |mut file| file.seek(position))
    }

    fn sync_all(&self) -> impl Future<Output = io::Result<()>> + Send {
        self.call(std::fs::File::sync_all)
    }

    fn sync_data(&self) -> impl Future<Output = io::Result<()>> + Send {
        self.call(std::fs::File::sync_data)
    }

    fn set_len(&self, size: u64) -> impl Future<Output = io::Result<()>> + Send {
        self.call(move |file| file.set_len(size))
    }

    fn metadata(&self) -> impl Future<Output = io::Result<Metadata>> + Send {
        self.call(std::fs::File::metadata)
    }

    fn set_permissions(&self, permissions: Permissions) -> impl Future<Output = io::Result<()>> + Send {
        self.call(move |file| file.set_permissions(permissions))
    }

    fn set_times(&self, times: FileTimes) -> impl Future<Output = io::Result<()>> + Send {
        self.call(move |file| file.set_times(times))
    }

    fn try_clone(&self) -> impl Future<Output = io::Result<Self>> + Send {
        let handle = self.handle.clone();
        let clone = self.call(std::fs::File::try_clone);
        async move { Ok(File { file: Arc::new(clone.await?), handle }) }
    }

    fn lock(&self) -> impl Future<Output = io::Result<()>> + Send {
        self.call(std::fs::File::lock)
    }

    fn lock_shared(&self) -> impl Future<Output = io::Result<()>> + Send {
        self.call(std::fs::File::lock_shared)
    }

    fn try_lock(&self) -> impl Future<Output = Result<(), TryLockError>> + Send {
        self.try_lock_with(std::fs::File::try_lock)
    }

    fn try_lock_shared(&self) -> impl Future<Output = Result<(), TryLockError>> + Send {
        self.try_lock_with(std::fs::File::try_lock_shared)
    }

    fn unlock(&self) -> impl Future<Output = io::Result<()>> + Send {
        self.call(std::fs::File::unlock)
    }
}

#[derive(Debug)]
struct ListState {
    entries: std::fs::ReadDir,
    /// Entries already read but not yet handed out. A call parks its entry here, so a cancelled `next_entry` loses nothing.
    ready: VecDeque<io::Result<std::fs::DirEntry>>,
}

/// The entries of a directory.
#[derive(Debug)]
pub struct ReadDir {
    state: Arc<Mutex<ListState>>,
    handle: SnapHandle,
}

impl GatotkacaReadDir for ReadDir {
    type DirEntry = DirEntry;

    fn next_entry(&mut self) -> impl Future<Output = io::Result<Option<DirEntry>>> + Send {
        let state = self.state.clone();
        let handle = self.handle.clone();
        let fetch = {
            let state = self.state.clone();
            run(&self.handle, move || {
                let mut state = lock(&state);
                if state.ready.is_empty()
                    && let Some(entry) = state.entries.next()
                {
                    state.ready.push_back(entry);
                }
            })
        };
        async move {
            fetch.await?;
            // Empty after a fetch means the listing is done.
            let next = lock(&state).ready.pop_front();
            next.transpose().map(|entry| entry.map(|entry| DirEntry { entry: Arc::new(entry), handle }))
        }
    }
}

/// An entry of a directory.
#[derive(Debug)]
pub struct DirEntry {
    entry: Arc<std::fs::DirEntry>,
    handle: SnapHandle,
}

impl DirEntry {
    fn call<T: Send + 'static>(
        &self,
        op: impl FnOnce(&std::fs::DirEntry) -> io::Result<T> + Send + 'static,
    ) -> impl Future<Output = io::Result<T>> + Send + 'static {
        let entry = self.entry.clone();
        let run = run(&self.handle, move || op(&entry));
        async move { run.await? }
    }
}

impl GatotkacaDirEntry for DirEntry {
    type Metadata = Metadata;

    fn path(&self) -> PathBuf {
        self.entry.path()
    }

    fn file_name(&self) -> OsString {
        self.entry.file_name()
    }

    fn metadata(&self) -> impl Future<Output = io::Result<Metadata>> + Send {
        self.call(std::fs::DirEntry::metadata)
    }

    fn file_type(&self) -> impl Future<Output = io::Result<FileType>> + Send {
        self.call(std::fs::DirEntry::file_type)
    }
}
