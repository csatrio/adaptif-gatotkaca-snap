//! One case on one runtime in a process of its own: `snap-bench snap|tokio|smol <workers> <case>`. Prints one number for each metric of
//! the case. `run.py` starts it, the runtimes in turn, and compares.
//!
//! All cases run inside a task, on the workers, and use the same code but for the calls in `Runtime`. smol gets its number of threads from
//! `SMOL_THREADS`, which `run.py` sets; by default it has one.

use std::future::{Future, poll_fn};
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

    fn spawn<T: Send + 'static>(&self, future: impl Future<Output = T> + Send + 'static) -> impl Future<Output = T> + Send + 'static;
    fn blocking(&self, work: fn()) -> impl Future<Output = ()> + Send;
    fn sleep(&self, time: Duration) -> impl Future + Send + 'static;
    /// Both ends of `count` connections over the loopback.
    fn connections(&self, count: usize) -> impl Future<Output = io::Result<Vec<(Self::Stream, Self::Stream)>>> + Send;
    fn poll_read(stream: &mut Self::Stream, cx: &mut Context<'_>, buf: &mut [u8]) -> Poll<io::Result<usize>>;
    fn poll_write(stream: &mut Self::Stream, cx: &mut Context<'_>, buf: &[u8]) -> Poll<io::Result<usize>>;
}

const ANY_PORT: SocketAddr = SocketAddr::new(std::net::IpAddr::V4(std::net::Ipv4Addr::LOCALHOST), 0);

// ===== the three =====

mod snap {
    use super::*;
    use adaptif_gatotkaca_runtime::net::{
        GatotkacaAsyncRead, GatotkacaAsyncWrite, GatotkacaListener, GatotkacaNet, GatotkacaTcpStream, ListenOptions,
    };
    use adaptif_gatotkaca_runtime::timers::GatotkacaTimer;
    use adaptif_gatotkaca_snap::{SnapHandle, SnapNet, net::TcpStream};

    #[derive(Clone)]
    pub struct Snap(pub SnapHandle);

    impl Runtime for Snap {
        type Stream = TcpStream;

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
        async fn connections(&self, count: usize) -> io::Result<Vec<(TcpStream, TcpStream)>> {
            let net = SnapNet::new(&self.0);
            let listener = net.bind_tcp(ANY_PORT, ListenOptions::new()).await?;
            let mut all = Vec::new();
            for _ in 0..count {
                let client = net.connect_tcp(listener.local_addr()?).await?;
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
    }
}

mod tokio_ {
    use super::*;
    use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};
    use tokio::net::{TcpListener, TcpStream};
    use tokio::runtime::Handle;

    #[derive(Clone)]
    pub struct Tokio(pub Handle);

    impl Runtime for Tokio {
        type Stream = TcpStream;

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
    }
}

mod smol_ {
    use super::*;
    use smol::io::{AsyncRead, AsyncWrite};
    use smol::net::{TcpListener, TcpStream};

    #[derive(Clone)]
    pub struct Smol;

    impl Runtime for Smol {
        type Stream = TcpStream;

        fn spawn<T: Send + 'static>(&self, future: impl Future<Output = T> + Send + 'static) -> impl Future<Output = T> + Send + 'static {
            smol::spawn(future)
        }
        async fn blocking(&self, work: fn()) {
            smol::unblock(work).await;
        }
        fn sleep(&self, time: Duration) -> impl Future + Send + 'static {
            smol::Timer::after(time)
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
                    let start = Instant::now();
                    while start.elapsed() < Duration::from_millis(5) {
                        std::hint::spin_loop();
                    }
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
                    let start = Instant::now();
                    while start.elapsed() < Duration::from_millis(20) {
                        std::hint::spin_loop();
                    }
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
            // What a timeout that does not fire costs: made, polled once, dropped.
            let batch = || async {
                for number in 1..=1000 {
                    let mut sleep = pin!(runtime.sleep(Duration::from_secs(30)));
                    let waits = poll_fn(|cx| Poll::Ready(sleep.as_mut().poll(cx).is_pending())).await;
                    assert!(waits);
                    // So that neither the budget of tokio nor that of snap runs out.
                    if number % 100 == 0 {
                        step_back().await;
                    }
                }
                1000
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
            let results = runtime.block_on(snap.clone().spawn(measure(snap, case)));
            if std::env::var_os("SNAP_STATS").is_some() {
                let handle = runtime.handle();
                let reactors = handle.reactors();
                eprintln!("wake-ups of the reactors' threads: {:?}", (0..reactors.len()).map(|index| reactors.wake_ups_of(index)).collect::<Vec<_>>());
            }
            results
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
