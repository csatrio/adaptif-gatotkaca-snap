//! The sockets of `net` do what those of the standard library do: the same scenarios run on both, and what they saw is compared.

use std::error::Error;
use std::fmt;
use std::io;
use std::num::NonZeroUsize;
use std::os::fd::AsFd;
use std::path::PathBuf;
use std::pin::pin;
use std::sync::atomic::{AtomicU32, Ordering::Relaxed};
use std::task::{Context, Poll, Waker};
use std::thread::JoinHandle;
use std::time::{Duration, Instant};

use adaptif_gatotkaca_runtime::timers::GatotkacaTimer;
use adaptif_gatotkaca_snap::net::SocketOptions;
use adaptif_gatotkaca_snap::{RuntimeConfig, SnapRuntime};
use adaptif_gatotkaca_snap_io::{listen_tcp, listen_unix};

type Test<T = ()> = Result<T, Box<dyn Error + Send + Sync>>;

fn join<T>(thread: JoinHandle<T>) -> Test<T> {
    thread.join().map_err(|_| "a thread panicked".into())
}

/// What a scenario saw, step by step.
#[derive(Default)]
struct Log(Vec<String>);

impl Log {
    fn note(&mut self, step: &str, seen: impl fmt::Debug) {
        self.0.push(format!("{step}: {seen:?}"));
    }

    /// A result: an error by its kind and number, or its text if it has no number. That of a connection that took too long we cannot make.
    fn told<T: fmt::Debug>(&mut self, step: &str, result: io::Result<T>) {
        match result {
            Ok(value) => self.note(step, value),
            Err(error) if error.raw_os_error().is_some() || error.kind() == io::ErrorKind::TimedOut => {
                self.note(step, (error.kind(), error.raw_os_error()));
            }
            Err(error) => self.note(step, (error.kind(), error.to_string())),
        }
    }
}

fn ms(ms: u64) -> Duration {
    Duration::from_millis(ms)
}

/// Write `bytes` to `socket` from another thread, after `wait`.
fn later(socket: &impl AsFd, wait: Duration, bytes: &'static [u8]) -> io::Result<JoinHandle<io::Result<()>>> {
    let mut socket = std::fs::File::from(socket.as_fd().try_clone_to_owned()?);
    Ok(std::thread::spawn(move || {
        std::thread::sleep(wait);
        io::Write::write_all(&mut socket, bytes)
    }))
}

/// A directory for sockets, removed at the end.
struct Place(PathBuf);

impl Place {
    fn new(what: &str) -> io::Result<Self> {
        static COUNT: AtomicU32 = AtomicU32::new(0);
        let number = COUNT.fetch_add(1, Relaxed);
        let place = Self(std::env::temp_dir().join(format!("gk-as-std-{}-{number}-{what}", std::process::id())));
        std::fs::create_dir(&place.0)?;
        Ok(place)
    }

    fn at(&self, name: &str) -> PathBuf {
        self.0.join(name)
    }

    fn name(&self, name: &str) -> String {
        format!("{}/{name}", self.0.display())
    }
}

impl Drop for Place {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

/// How many bytes a result speaks of.
trait Count {
    fn count(&self, room: usize) -> usize;
}

impl Count for usize {
    fn count(&self, _room: usize) -> usize {
        *self
    }
}

impl<A> Count for (usize, A) {
    fn count(&self, _room: usize) -> usize {
        self.0
    }
}

/// `read_exact` fills all of it.
impl Count for () {
    fn count(&self, room: usize) -> usize {
        room
    }
}

/// Of the buffers `bufs`, one after the other, what holds the first `n` bytes.
fn filled(mut n: usize, bufs: Vec<Vec<u8>>) -> Vec<Vec<u8>> {
    let mut part = |mut buf: Vec<u8>| {
        buf.truncate(n);
        n -= buf.len();
        buf
    };
    bufs.into_iter().map(&mut part).collect()
}

/// The sockets of the standard library.
mod on_std {
    use std::{
        io::{IoSlice, IoSliceMut, Read as _, Write as _},
        net::{Ipv4Addr, Ipv6Addr, Shutdown, SocketAddr, TcpListener, TcpStream, UdpSocket},
        os::{
            linux::net::{SocketAddrExt as _, TcpStreamExt as _},
            unix::net::{UnixDatagram, UnixListener, UnixStream},
        },
    };

    use super::*;

    pub type Handle<'a> = ();

    macro_rules! new {
        ($handle:ident, $make:expr) => {{
            let () = $handle;
            $make
        }};
    }
    macro_rules! wait {
        ($handle:ident, $make:expr) => {
            new!($handle, $make)
        };
        ($call:expr) => {
            $call
        };
    }
    macro_rules! adopt {
        ($handle:ident, $type:ident, $socket:expr) => {{
            let () = $handle;
            io::Result::<$type>::Ok($socket)
        }};
    }
    macro_rules! get {
        ($from:ident.$how:ident($room:expr)) => {{
            let mut buf = vec![0; $room];
            let result = (&$from).$how(&mut buf);
            result.map(|seen| {
                buf.truncate(Count::count(&seen, $room));
                (seen, buf)
            })
        }};
    }
    macro_rules! put {
        ($to:ident.$how:ident($bytes:expr $(, $address:expr)?)) => {
            (&$to).$how($bytes $(, $address)?)
        };
    }
    macro_rules! get_all {
        ($from:ident.$how:ident($rooms:expr)) => {{
            let mut bufs: Vec<Vec<u8>> = $rooms.into_iter().map(|room| vec![0; room]).collect();
            let result = {
                let mut slices: Vec<_> = bufs.iter_mut().map(|buf| IoSliceMut::new(buf)).collect();
                (&$from).$how(&mut slices)
            };
            result.map(|n| (n, filled(n, bufs)))
        }};
    }
    macro_rules! put_all {
        ($to:ident.$how:ident($pieces:expr)) => {{
            let pieces: [&[u8]; _] = $pieces;
            (&$to).$how(&pieces.map(IoSlice::new))
        }};
    }
    macro_rules! get_to_end {
        ($from:ident) => {{
            let mut buf = Vec::new();
            (&$from).read_to_end(&mut buf).map(|n| (n, buf))
        }};
    }

    include!("as_std/scenarios.rs");
}

/// Ours.
mod on_snap {
    use std::io::{IoSlice, IoSliceMut};
    use std::net::{Ipv4Addr, Ipv6Addr, Shutdown, SocketAddr};
    use std::os::linux::net::SocketAddrExt as _;

    use adaptif_gatotkaca_snap::SnapHandle;
    use adaptif_gatotkaca_snap::net::{Linger, TcpListener, TcpStream, UdpSocket, UnixDatagram, UnixListener, UnixStream};

    use super::*;

    pub type Handle<'a> = &'a SnapHandle;

    /// Options that change nothing: every other time there is one, with which the steps of `bind` are our own.
    fn options() -> SocketOptions {
        static COUNT: AtomicU32 = AtomicU32::new(0);
        if COUNT.fetch_add(1, Relaxed).is_multiple_of(2) { SocketOptions::new() } else { SocketOptions::new().linger(Linger::Off) }
    }

    macro_rules! new {
        // What is made without an address takes no options.
        ($handle:ident, $type:ident::pair()) => {
            $type::pair($handle)
        };
        ($handle:ident, $type:ident::unbound()) => {
            $type::unbound($handle)
        };
        ($handle:ident, $type:ident::$make:ident($($argument:expr),*)) => {
            $type::$make($handle $(, $argument)*, &options())
        };
    }
    macro_rules! wait {
        ($handle:ident, $type:ident::$make:ident($($argument:expr),*)) => {
            $type::$make($handle $(, $argument)*, &options()).await
        };
        ($call:expr) => {
            $call.await
        };
    }
    macro_rules! adopt {
        ($handle:ident, $type:ident, $socket:expr) => {
            $type::from_std($handle, $socket)
        };
    }
    macro_rules! get {
        ($from:ident.$how:ident($room:expr)) => {{
            let mut buf = vec![0xAA; $room];
            let result = $from.$how(&mut buf).await;
            result.map(|seen| {
                buf.truncate(Count::count(&seen, $room));
                (seen, buf)
            })
        }};
    }
    macro_rules! put {
        ($to:ident.$how:ident($bytes:expr $(, $address:expr)?)) => {
            $to.$how($bytes $(, $address)?).await
        };
    }
    macro_rules! get_all {
        ($from:ident.$how:ident($rooms:expr)) => {{
            let mut bufs: Vec<Vec<u8>> = $rooms.into_iter().map(|room| vec![0xAA; room]).collect();
            let result = {
                let mut slices: Vec<_> = bufs.iter_mut().map(|buf| IoSliceMut::new(buf)).collect();
                $from.$how(&mut slices).await
            };
            result.map(|n| (n, filled(n, bufs)))
        }};
    }
    macro_rules! put_all {
        ($to:ident.$how:ident($pieces:expr)) => {{
            let pieces: [&[u8]; _] = $pieces;
            $to.$how(&pieces.map(IoSlice::new)).await
        }};
    }
    macro_rules! get_to_end {
        ($from:ident) => {{
            let mut buf = Vec::new();
            $from.read_to_end(&mut buf).await.map(|n| (n, buf))
        }};
    }

    include!("as_std/scenarios.rs");
}

/// The runtimes, with the number of workers. None: that of the calling thread.
const RUNTIMES: [(&str, usize); 3] = [("the runtime of a thread", 0), ("one worker", 1), ("four workers", 4)];

/// What is different in `ours`.
fn compare(theirs: &[String], ours: &[String], what: &str) {
    let different: Vec<_> = theirs.iter().zip(ours).filter(|(theirs, ours)| theirs != ours).collect();
    assert!(different.is_empty() && ours.len() == theirs.len(), "{what}, theirs and ours: {different:#?}");
}

#[test]
fn the_sockets_do_what_those_of_the_standard_library_do() -> Test {
    // They mostly wait for limits of time: so all at once, each on a thread of its own.
    let theirs = std::thread::spawn(|| match pin!(on_std::all(())).poll(&mut Context::from_waker(Waker::noop())) {
        Poll::Ready(log) => log,
        Poll::Pending => Err("the standard library does not wait in this way".into()),
    });
    let ours = RUNTIMES.map(|(what, workers)| {
        let thread = std::thread::spawn(move || {
            let runtime = match workers {
                0 => SnapRuntime::current_thread(&RuntimeConfig::default()),
                workers => SnapRuntime::new(&RuntimeConfig { worker_threads: NonZeroUsize::new(workers), ..RuntimeConfig::default() }),
            }?;
            let handle = runtime.handle();
            // In a task, and so also with a budget.
            let all = handle.clone().timeout(Duration::from_secs(30), async move { on_snap::all(&handle).await });
            runtime.block_on(runtime.handle().spawn(all))??
        });
        (what, thread)
    });
    let theirs = join(theirs)??;
    assert!(theirs.len() > 160, "{} steps", theirs.len());
    for (what, thread) in ours {
        compare(&theirs, &join(thread)??, what);
    }
    if std::env::var_os("SHOW").is_some() {
        println!("{}", theirs.join("\n"));
    }
    Ok(())
}
