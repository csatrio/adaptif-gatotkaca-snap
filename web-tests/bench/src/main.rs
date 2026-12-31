//! One case on one runtime in a process of its own: `snap-bench snap|tokio|smol <workers> <case>`. Prints one number for each metric of
//! the case. `run.py` starts it, the runtimes in turn, and compares.
//!
//! All cases run inside a task, on the workers, and use the same code but for the calls in `Runtime`. smol gets its number of threads from
//! `SMOL_THREADS`, which `run.py` sets; by default it has one.

use std::future::{Future, pending, poll_fn};
use std::hint::black_box;
use std::io;
use std::net::SocketAddr;
use std::num::NonZeroUsize;
use std::pin::{Pin, pin};
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll, Waker};
use std::time::{Duration, Instant};

/// Not measured, before the measurement.
const WARM_UP: Duration = Duration::from_millis(100);
const MEASURE: Duration = Duration::from_millis(400);

trait Runtime: Clone + Send + Sync + 'static {
    type Stream: Send + 'static;
    /// What it reads into: a `BytesMut` where the runtime can fill one, else bytes that are initialized.
    type Buffer: Send + 'static;
    type File: Send + 'static;

    fn spawn<T: Send + 'static>(&self, future: impl Future<Output = T> + Send + 'static) -> impl Future<Output = T> + Send + 'static;
    fn blocking(&self, work: fn()) -> impl Future<Output = ()> + Send;
    fn sleep(&self, time: Duration) -> impl Future + Send + 'static;
    /// `future`, for no longer than `time`.
    fn timeout(&self, time: Duration, future: impl Future + Send + 'static) -> impl Future + Send + 'static;
    /// Both ends of `count` connections over the loopback.
    fn connections(&self, count: usize) -> impl Future<Output = io::Result<Vec<(Self::Stream, Self::Stream)>>> + Send;
    fn poll_read(stream: &mut Self::Stream, cx: &mut Context<'_>, buf: &mut [u8]) -> Poll<io::Result<usize>>;
    fn poll_write(stream: &mut Self::Stream, cx: &mut Context<'_>, buf: &[u8]) -> Poll<io::Result<usize>>;
    fn buffer(room: usize) -> Self::Buffer;
    /// One read into all the room of the buffer, over what the last one left there.
    fn read_into(stream: &mut Self::Stream, buffer: &mut Self::Buffer) -> impl Future<Output = io::Result<usize>> + Send;
    fn open(&self, path: &std::path::Path) -> impl Future<Output = io::Result<Self::File>> + Send;
    /// Reads `len` bytes from `offset` on, or to the end of the file, into memory of their own. Says how many there were.
    fn read_part(file: &mut Self::File, len: usize, offset: u64) -> impl Future<Output = io::Result<usize>> + Send;
}

const ANY_PORT: SocketAddr = SocketAddr::new(std::net::IpAddr::V4(std::net::Ipv4Addr::LOCALHOST), 0);

// ===== the three =====

mod snap {
    use super::*;
    use adaptif_gatotkaca_runtime::bytes::BytesMut;
    use adaptif_gatotkaca_runtime::fs::{GatotkacaFile, GatotkacaFs};
    use adaptif_gatotkaca_runtime::net::{
        GatotkacaAsyncRead, GatotkacaAsyncWrite, GatotkacaListener, GatotkacaNet, GatotkacaTcpStream, ListenOptions,
    };
    use adaptif_gatotkaca_runtime::timers::GatotkacaTimer;
    use adaptif_gatotkaca_snap::{SnapFs, SnapHandle, SnapNet, fs::File, net::TcpStream};

    #[derive(Clone)]
    pub struct Snap(pub SnapHandle);

    impl Runtime for Snap {
        type Stream = TcpStream;
        type Buffer = BytesMut;
        type File = File;

        fn spawn<T: Send + 'static>(&self, future: impl Future<Output = T> + Send + 'static) -> impl Future<Output = T> + Send + 'static {
            let task = self.0.spawn(future);
            async { task.await.unwrap() }
        }
        async fn blocking(&self, work: fn()) {
            self.0.spawn_blocking(work).await.unwrap();
        }
        fn sleep(&self, time: Duration) -> impl Future + Send + 'static {
            GatotkacaTimer::sleep(&self.0, time)
        }
        fn timeout(&self, time: Duration, future: impl Future + Send + 'static) -> impl Future + Send + 'static {
            GatotkacaTimer::timeout(&self.0, time, future)
        }
        async fn connections(&self, count: usize) -> io::Result<Vec<(TcpStream, TcpStream)>> {
            let net = SnapNet::new(&self.0);
            let listener = net.bind_tcp(ANY_PORT, ListenOptions::new()).await?;
            let mut all = Vec::new();
            for _ in 0..count {
                let client = net.connect_tcp(listener.local_addr()?).await?;
                let (server, _) = listener.accept().await?;
                client.set_nodelay(true)?;
                server.set_nodelay(true)?;
                all.push((client.into(), server.into()));
            }
            Ok(all)
        }
        fn poll_read(stream: &mut TcpStream, cx: &mut Context<'_>, buf: &mut [u8]) -> Poll<io::Result<usize>> {
            Pin::new(stream).poll_read(cx, buf)
        }
        fn poll_write(stream: &mut TcpStream, cx: &mut Context<'_>, buf: &[u8]) -> Poll<io::Result<usize>> {
            Pin::new(stream).poll_write(cx, buf)
        }
        fn buffer(room: usize) -> BytesMut {
            BytesMut::with_capacity(room)
        }
        async fn read_into(stream: &mut TcpStream, buffer: &mut BytesMut) -> io::Result<usize> {
            buffer.clear();
            stream.read_buf(buffer).await
        }
        async fn open(&self, path: &std::path::Path) -> io::Result<File> {
            SnapFs::new(&self.0).open(path).await
        }
        async fn read_part(file: &mut File, len: usize, offset: u64) -> io::Result<usize> {
            file.read_bytes_at(len, offset).await.map(|bytes| black_box(bytes).len())
        }
    }
}

mod tokio_ {
    use super::*;
    use adaptif_gatotkaca_runtime::bytes::BytesMut;
    use tokio::fs::File;
    use tokio::io::{AsyncRead, AsyncReadExt, AsyncSeekExt, AsyncWrite, ReadBuf};
    use tokio::net::{TcpListener, TcpStream};
    use tokio::runtime::Handle;

    #[derive(Clone)]
    pub struct Tokio(pub Handle);

    impl Runtime for Tokio {
        type Stream = TcpStream;
        type Buffer = BytesMut;
        type File = File;

        fn spawn<T: Send + 'static>(&self, future: impl Future<Output = T> + Send + 'static) -> impl Future<Output = T> + Send + 'static {
            let task = self.0.spawn(future);
            async { task.await.unwrap() }
        }
        async fn blocking(&self, work: fn()) {
            self.0.spawn_blocking(work).await.unwrap();
        }
        fn sleep(&self, time: Duration) -> impl Future + Send + 'static {
            tokio::time::sleep(time)
        }
        fn timeout(&self, time: Duration, future: impl Future + Send + 'static) -> impl Future + Send + 'static {
            tokio::time::timeout(time, future)
        }
        async fn connections(&self, count: usize) -> io::Result<Vec<(TcpStream, TcpStream)>> {
            let listener = TcpListener::bind(ANY_PORT).await?;
            let mut all = Vec::new();
            for _ in 0..count {
                let client = TcpStream::connect(listener.local_addr()?).await?;
                let (server, _) = listener.accept().await?;
                client.set_nodelay(true)?;
                server.set_nodelay(true)?;
                all.push((client, server));
            }
            Ok(all)
        }
        fn poll_read(stream: &mut TcpStream, cx: &mut Context<'_>, buf: &mut [u8]) -> Poll<io::Result<usize>> {
            let mut read = ReadBuf::new(buf);
            Pin::new(stream).poll_read(cx, &mut read).map_ok(|()| read.filled().len())
        }
        fn poll_write(stream: &mut TcpStream, cx: &mut Context<'_>, buf: &[u8]) -> Poll<io::Result<usize>> {
            Pin::new(stream).poll_write(cx, buf)
        }
        fn buffer(room: usize) -> BytesMut {
            BytesMut::with_capacity(room)
        }
        async fn read_into(stream: &mut TcpStream, buffer: &mut BytesMut) -> io::Result<usize> {
            buffer.clear();
            stream.read_buf(buffer).await
        }
        async fn open(&self, path: &std::path::Path) -> io::Result<File> {
            File::open(path).await
        }
        async fn read_part(file: &mut File, len: usize, offset: u64) -> io::Result<usize> {
            let mut bytes = Vec::with_capacity(len);
            file.seek(io::SeekFrom::Start(offset)).await?;
            file.take(len as u64).read_to_end(&mut bytes).await?;
            Ok(black_box(bytes).len())
        }
    }
}

mod smol_ {
    use super::*;
    use smol::fs::File;
    use smol::io::{AsyncRead, AsyncReadExt, AsyncSeekExt, AsyncWrite};
    use smol::net::{TcpListener, TcpStream};

    #[derive(Clone)]
    pub struct Smol;

    impl Runtime for Smol {
        type Stream = TcpStream;
        type Buffer = Vec<u8>;
        type File = File;

        fn spawn<T: Send + 'static>(&self, future: impl Future<Output = T> + Send + 'static) -> impl Future<Output = T> + Send + 'static {
            smol::spawn(future)
        }
        async fn blocking(&self, work: fn()) {
            smol::unblock(work).await;
        }
        fn sleep(&self, time: Duration) -> impl Future + Send + 'static {
            smol::Timer::after(time)
        }
        fn timeout(&self, time: Duration, future: impl Future + Send + 'static) -> impl Future + Send + 'static {
            smol::future::or(async { Some(future.await) }, async move {
                smol::Timer::after(time).await;
                None
            })
        }
        async fn connections(&self, count: usize) -> io::Result<Vec<(TcpStream, TcpStream)>> {
            let listener = TcpListener::bind(ANY_PORT).await?;
            let mut all = Vec::new();
            for _ in 0..count {
                let client = TcpStream::connect(listener.local_addr()?).await?;
                let (server, _) = listener.accept().await?;
                client.set_nodelay(true)?;
                server.set_nodelay(true)?;
                all.push((client, server));
            }
            Ok(all)
        }
        fn poll_read(stream: &mut TcpStream, cx: &mut Context<'_>, buf: &mut [u8]) -> Poll<io::Result<usize>> {
            Pin::new(stream).poll_read(cx, buf)
        }
        fn poll_write(stream: &mut TcpStream, cx: &mut Context<'_>, buf: &[u8]) -> Poll<io::Result<usize>> {
            Pin::new(stream).poll_write(cx, buf)
        }
        fn buffer(room: usize) -> Vec<u8> {
            vec![0; room]
        }
        async fn read_into(stream: &mut TcpStream, buffer: &mut Vec<u8>) -> io::Result<usize> {
            stream.read(buffer).await
        }
        async fn open(&self, path: &std::path::Path) -> io::Result<File> {
            File::open(path).await
        }
        async fn read_part(file: &mut File, len: usize, offset: u64) -> io::Result<usize> {
            let mut bytes = Vec::with_capacity(len);
            file.seek(io::SeekFrom::Start(offset)).await?;
            file.take(len as u64).read_to_end(&mut bytes).await?;
            Ok(black_box(bytes).len())
        }
    }
}

// ===== what the cases share =====

/// Repeats `batch`, which says how many operations it did, and gives the nanoseconds of one.
async fn per_operation<F: Future<Output = usize>>(mut batch: impl FnMut() -> F) -> f64 {
    let warm_up = Instant::now();
    while warm_up.elapsed() < WARM_UP {
        batch().await;
    }
    let (start, mut operations) = (Instant::now(), 0);
    while start.elapsed() < MEASURE {
        operations += batch().await;
    }
    start.elapsed().as_nanos() as f64 / operations as f64
}

/// Makes a future that waits, polls it once and drops it, a thousand times.
async fn drop_waiting<F: Future>(mut make: impl FnMut() -> F) -> usize {
    for number in 1..=1000 {
        let mut waiting = pin!(make());
        assert!(poll_fn(|cx| Poll::Ready(waiting.as_mut().poll(cx).is_pending())).await);
        // So that neither the budget of tokio nor that of snap runs out.
        if number % 100 == 0 {
            step_back().await;
        }
    }
    1000
}

/// For a case that keeps something between its operations: goes on through the warm-up and the measurement, and counts.
struct Meter {
    begin: Instant,
    since: Option<Instant>,
    operations: usize,
}

impl Meter {
    fn new() -> Self {
        Self { begin: Instant::now(), since: None, operations: 0 }
    }

    /// Asked before each operation.
    fn goes_on(&mut self) -> bool {
        let Some(since) = self.since else {
            if self.begin.elapsed() >= WARM_UP {
                self.since = Some(Instant::now());
            }
            return true;
        };
        self.operations += 1;
        since.elapsed() < MEASURE
    }

    /// The nanoseconds of one operation.
    fn each(&self) -> f64 {
        self.since.unwrap().elapsed().as_nanos() as f64 / self.operations as f64
    }
}

/// The value below which `part` of the samples are.
fn percentile(samples: &mut [f64], part: f64) -> f64 {
    samples.sort_by(f64::total_cmp);
    samples[((samples.len() - 1) as f64 * part) as usize]
}

/// Ready at the second poll, and woken by the first. The same for all, since each runtime's own does something else.
async fn step_back() {
    let mut polled = false;
    poll_fn(|cx| {
        if std::mem::replace(&mut polled, true) {
            return Poll::Ready(());
        }
        cx.waker().wake_by_ref();
        Poll::Pending
    })
    .await;
}

/// Keeps the thread busy for `time`.
fn compute(time: Duration) {
    let start = Instant::now();
    while start.elapsed() < time {
        std::hint::spin_loop();
    }
}

/// Two tasks that go in turns, each waking the other.
#[derive(Default)]
struct Turns(Mutex<(usize, [Option<Waker>; 2])>);

impl Turns {
    async fn play(&self, me: usize, rounds: usize) {
        for round in 0..rounds {
            let mine = 2 * round + me;
            poll_fn(|cx| {
                let mut turns = self.0.lock().unwrap();
                if turns.0 == mine {
                    return Poll::Ready(());
                }
                turns.1[me] = Some(cx.waker().clone());
                Poll::Pending
            })
            .await;
            let other = {
                let mut turns = self.0.lock().unwrap();
                turns.0 += 1;
                turns.1[1 - me].take()
            };
            if let Some(other) = other {
                other.wake();
            }
        }
    }
}

async fn read_exact<R: Runtime>(stream: &mut R::Stream, buf: &mut [u8]) -> io::Result<bool> {
    let mut done = 0;
    while done < buf.len() {
        match poll_fn(|cx| R::poll_read(stream, cx, &mut buf[done..])).await? {
            0 => return Ok(false),
            read => done += read,
        }
    }
    Ok(true)
}

async fn write_all<R: Runtime>(stream: &mut R::Stream, buf: &[u8]) -> io::Result<()> {
    let mut done = 0;
    while done < buf.len() {
        done += poll_fn(|cx| R::poll_write(stream, cx, &buf[done..])).await?;
    }
    Ok(())
}

const MESSAGE: usize = 64;

async fn echo<R: Runtime>(mut stream: R::Stream) {
    let mut buf = [0; MESSAGE];
    while read_exact::<R>(&mut stream, &mut buf).await.unwrap() {
        write_all::<R>(&mut stream, &buf).await.unwrap();
    }
}

// ===== the cases =====

async fn pairs<R: Runtime>(runtime: &R, count: usize) -> f64 {
    const ROUNDS: usize = 200;
    per_operation(|| async {
        let tasks: Vec<_> = (0..count)
            .flat_map(|_| {
                let turns = Arc::new(Turns::default());
                [0, 1].map(|me| {
                    let turns = turns.clone();
                    runtime.spawn(async move { turns.play(me, ROUNDS).await })
                })
            })
            .collect();
        for task in tasks {
            task.await;
        }
        count * ROUNDS * 2
    })
    .await
}

/// Round trips in microseconds: the median, the 99th percentile, and the time for one with all connections together.
async fn round_trips<R: Runtime>(runtime: &R, count: usize) -> Vec<f64> {
    let mut clients = Vec::new();
    for (mut client, server) in runtime.connections(count).await.unwrap() {
        let echoing = runtime.spawn(echo::<R>(server));
        let client = runtime.spawn(async move {
            let (mut buf, mut samples) = ([7; MESSAGE], Vec::new());
            let (begin, mut since) = (Instant::now(), None);
            while since.is_none_or(|since: Instant| since.elapsed() < MEASURE) {
                let sent = Instant::now();
                write_all::<R>(&mut client, &buf).await.unwrap();
                assert!(read_exact::<R>(&mut client, &mut buf).await.unwrap());
                if since.is_some() {
                    samples.push(sent.elapsed().as_nanos() as f64 / 1000.0);
                } else if begin.elapsed() > WARM_UP {
                    since = Some(Instant::now());
                }
            }
            samples
        });
        clients.push((client, echoing));
    }
    let mut samples = Vec::new();
    for (client, echoing) in clients {
        samples.extend(client.await);
        echoing.await;
    }
    let each = MEASURE.as_micros() as f64 / samples.len() as f64;
    vec![percentile(&mut samples, 0.5), percentile(&mut samples, 0.99), each]
}

/// Connects, accepts and closes, one after the other, in microseconds. A fixed number and not a time: each leaves an entry in the tables of the
/// system for a minute or two, which must not fill up. So the listener is a new one now and then, for ports to be free.
async fn connects<R: Runtime>(runtime: &R) -> f64 {
    const EACH: usize = 100;
    drop(runtime.connections(EACH).await.unwrap());
    let start = Instant::now();
    for _ in 0..20 {
        drop(runtime.connections(EACH).await.unwrap());
    }
    start.elapsed().as_nanos() as f64 / (20 * EACH) as f64 / 1000.0
}

/// Sends a small message and reads it, by one task, so that it is there when it is read. The buffer has much more room than is needed, as a
/// server's has that does not know what comes. `kept`: a new buffer for each message, as if the last one was handed on.
async fn small_reads<R: Runtime>(runtime: &R, room: usize, kept: bool) -> f64 {
    let (mut client, mut server) = runtime.connections(1).await.unwrap().remove(0);
    let mut buffer = R::buffer(room);
    let mut meter = Meter::new();
    while meter.goes_on() {
        write_all::<R>(&mut client, &[7; MESSAGE]).await.unwrap();
        if kept {
            buffer = R::buffer(room);
        }
        assert_eq!(R::read_into(&mut server, &mut buffer).await.unwrap(), MESSAGE);
    }
    meter.each()
}

/// Reads `len` bytes of a file that is in the page cache, of which there are only `there` before its end.
async fn file_reads<R: Runtime>(runtime: &R, len: usize, there: usize) -> f64 {
    const SIZE: usize = 4 << 20;
    let path = std::env::temp_dir().join(format!("snap-bench-{}", std::process::id()));
    std::fs::write(&path, vec![7; SIZE]).unwrap();
    let mut file = runtime.open(&path).await.unwrap();
    std::fs::remove_file(&path).unwrap();
    let mut meter = Meter::new();
    while meter.goes_on() {
        assert_eq!(R::read_part(&mut file, len, (SIZE - there) as u64).await.unwrap(), there);
    }
    meter.each() / 1000.0
}

async fn measure<R: Runtime>(runtime: R, case: String) -> Vec<f64> {
    match case.as_str() {
        "spawn" => {
            let batch = || async {
                let tasks: Vec<_> = (0..1000).map(|number| runtime.spawn(async move { black_box(number) })).collect();
                for task in tasks {
                    black_box(task.await);
                }
                1000
            };
            vec![per_operation(batch).await]
        }
        "yield" => {
            let batch = || async {
                let tasks: Vec<_> = (0..64)
                    .map(|_| {
                        runtime.spawn(async {
                            for _ in 0..200 {
                                step_back().await;
                            }
                        })
                    })
                    .collect();
                for task in tasks {
                    task.await;
                }
                64 * 200
            };
            vec![per_operation(batch).await]
        }
        "wake-1" => vec![pairs(&runtime, 1).await],
        "wake-64" => vec![pairs(&runtime, 64).await],
        "tcp-1" => round_trips(&runtime, 1).await[..2].to_vec(),
        "tcp-64" => round_trips(&runtime, 64).await[1..].to_vec(),
        "tcp-busy" => {
            // One connection, while a task on another one computes for 5 ms after each message it gets.
            let stop = Arc::new(std::sync::atomic::AtomicBool::new(false));
            let (mut busy, server) = runtime.connections(1).await.unwrap().remove(0);
            let stops = stop.clone();
            let echoing = runtime.spawn(echo::<R>(server));
            let computing = runtime.spawn(async move {
                let mut buf = [7; MESSAGE];
                while !stops.load(std::sync::atomic::Ordering::Relaxed) {
                    write_all::<R>(&mut busy, &buf).await.unwrap();
                    assert!(read_exact::<R>(&mut busy, &mut buf).await.unwrap());
                    compute(Duration::from_millis(5));
                }
            });
            let result = round_trips(&runtime, 1).await[..2].to_vec();
            stop.store(true, std::sync::atomic::Ordering::Relaxed);
            computing.await;
            echoing.await;
            result
        }
        "timer-busy" => {
            // One task computes for 20 ms as soon as its timer fires. That of the other is due 3 ms later, and nothing else happens meanwhile.
            let mut late = Vec::new();
            for _ in 0..25 {
                let (first, second) = (runtime.clone(), runtime.clone());
                let computing = runtime.spawn(async move {
                    first.sleep(Duration::from_millis(5)).await;
                    compute(Duration::from_millis(20));
                });
                let time = Duration::from_millis(8);
                let waiting = runtime.spawn(async move {
                    let start = Instant::now();
                    second.sleep(time).await;
                    (start.elapsed() - time).as_nanos() as f64 / 1000.0
                });
                late.push(waiting.await);
                computing.await;
            }
            vec![percentile(&mut late, 0.5), percentile(&mut late, 0.95)]
        }
        "timers" => {
            // 10,000 at a time, each for 5 to 100 ms. How late, in microseconds.
            let mut late = Vec::new();
            for round in 0..5 {
                let tasks: Vec<_> = (0..10_000_u64)
                    .map(|number| {
                        let sleeper = runtime.clone();
                        let time = Duration::from_micros(5_000 + number.wrapping_mul(7919) % 95_000);
                        runtime.spawn(async move {
                            let start = Instant::now();
                            sleeper.sleep(time).await;
                            (start.elapsed() - time).as_nanos() as f64 / 1000.0
                        })
                    })
                    .collect();
                for task in tasks {
                    let sample = task.await;
                    if round > 0 {
                        late.push(sample);
                    }
                }
            }
            vec![percentile(&mut late, 0.5), percentile(&mut late, 0.99)]
        }
        "timeout" => {
            // A sleep that is dropped before its time: made, polled once, dropped. In snap a global timer.
            let batch = || async { drop_waiting(|| runtime.sleep(Duration::from_secs(30))).await };
            vec![per_operation(batch).await]
        }
        "limit" => {
            // The same around a future that waits. In snap a local timer.
            let batch = || async { drop_waiting(|| runtime.timeout(Duration::from_secs(30), pending::<()>())).await };
            vec![per_operation(batch).await]
        }
        "limits" => {
            // 64 tasks at it, on all workers. For each, the time of all together.
            let batch = || async {
                let tasks: Vec<_> = (0..64)
                    .map(|_| {
                        let limits = runtime.clone();
                        runtime.spawn(async move { drop_waiting(|| limits.timeout(Duration::from_secs(30), pending::<()>())).await })
                    })
                    .collect();
                let mut all = 0;
                for task in tasks {
                    all += task.await;
                }
                all
            };
            vec![per_operation(batch).await]
        }
        "blocking" => {
            let batch = || async {
                for _ in 0..100 {
                    runtime.blocking(|| {}).await;
                }
                100
            };
            vec![per_operation(batch).await / 1000.0]
        }
        "read-16k" => vec![small_reads(&runtime, 16 << 10, false).await],
        "read-1m" => vec![small_reads(&runtime, 1 << 20, false).await],
        "read-new-400k" => vec![small_reads(&runtime, 400 << 10, true).await],
        "connect" => vec![connects(&runtime).await],
        "file-1m" => vec![file_reads(&runtime, 1 << 20, 1 << 20).await],
        "file-end" => vec![file_reads(&runtime, 64 << 10, 100).await],
        _ => panic!("no case {case}"),
    }
}

fn main() {
    let [name, workers, case] = std::env::args().skip(1).collect::<Vec<_>>().try_into().expect("runtime, workers, case");
    let workers: NonZeroUsize = workers.parse().unwrap();
    let results = match name.as_str() {
        "snap" => {
            let config = adaptif_gatotkaca_snap::RuntimeConfig { worker_threads: Some(workers), ..Default::default() };
            let runtime = adaptif_gatotkaca_snap::SnapRuntime::new(&config).unwrap();
            let snap = snap::Snap(runtime.handle());
            runtime.block_on(snap.clone().spawn(measure(snap, case)))
        }
        "tokio" => {
            let runtime = tokio::runtime::Builder::new_multi_thread().worker_threads(workers.get()).enable_all().build().unwrap();
            let tokio = tokio_::Tokio(runtime.handle().clone());
            runtime.block_on(tokio.clone().spawn(measure(tokio, case)))
        }
        "smol" => {
            assert_eq!(std::env::var("SMOL_THREADS").as_deref(), Ok(workers.to_string().as_str()));
            smol::block_on(smol_::Smol.spawn(measure(smol_::Smol, case)))
        }
        _ => panic!("no runtime {name}"),
    };
    println!("{}", results.iter().map(f64::to_string).collect::<Vec<_>>().join(" "));
}
