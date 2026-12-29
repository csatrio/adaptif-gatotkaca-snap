//! What snap promises beyond the interface.
#![allow(clippy::unwrap_used, clippy::expect_used, reason = "in a test, a missing value is the failure")]

use std::cell::RefCell;
use std::collections::HashSet;
use std::future::Future;
use std::num::NonZeroUsize;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::task::{Context, Wake, Waker};
use std::thread;
use std::time::{Duration, Instant};

use adaptif_gatotkaca_runtime::fs::GatotkacaFs;
use adaptif_gatotkaca_runtime::net::{
    GatotkacaDatagramSocket, GatotkacaListener, GatotkacaNet, GatotkacaStreamRead, GatotkacaStreamWrite, ListenOptions,
};
use adaptif_gatotkaca_runtime::runtime::ShutdownResult;
use adaptif_gatotkaca_runtime::task_local::GatotkacaTaskLocal;
use adaptif_gatotkaca_runtime::timers::{GatotkacaDeadline, GatotkacaInterval, GatotkacaTimer};
use adaptif_gatotkaca_snap::contracts::task::{Spawn, TaskHandle};
use adaptif_gatotkaca_snap::net::TcpStream;
use adaptif_gatotkaca_snap::timers::TimerScope;
use adaptif_gatotkaca_snap::{RuntimeConfig, SnapFs, SnapNet, SnapRuntime, task_local};

fn config(workers: usize) -> RuntimeConfig {
    RuntimeConfig { worker_threads: NonZeroUsize::new(workers), max_blocking_threads: NonZeroUsize::new(4) }
}

/// Sees nothing of the executor but the contract.
fn spawn_answer<S: Spawn>(executor: &S) -> S::JoinHandle<u32> {
    executor.spawn(async { 21 * 2 })
}

fn spawn_and_abort<S: Spawn>(executor: &S) -> S::JoinHandle<()> {
    let handle = executor.spawn(std::future::pending::<()>());
    assert!(!handle.is_finished());
    handle.abort();
    handle
}

#[test]
fn generic_code_spawns_through_the_contract() {
    let rt = SnapRuntime::new(&RuntimeConfig::default()).unwrap();
    let handle = rt.handle();
    assert_eq!(rt.block_on(spawn_answer(&handle)).unwrap(), 42);
    assert!(rt.block_on(spawn_and_abort(&handle)).unwrap_err().is_cancelled());
}

/// Two ends of one TCP connection.
fn pair(rt: &SnapRuntime, net: &SnapNet) -> (TcpStream, TcpStream) {
    rt.block_on(async {
        let listener = net.bind_tcp("127.0.0.1:0".parse().unwrap(), ListenOptions::new()).await.unwrap();
        let client = net.connect_tcp(listener.local_addr().unwrap()).await.unwrap();
        (client, listener.accept().await.unwrap().0)
    })
}

/// The user's requirement: a task thread serves any number of tasks that wait, on timers and on sockets.
#[test]
fn one_task_thread_serves_thousands_of_timers_and_sockets_at_once() {
    const TIMERS: usize = 10_000;
    // Few enough for the limit of open files on macOS, 256.
    const PAIRS: usize = 40;
    let rt = SnapRuntime::new(&config(1)).unwrap();
    let handle = rt.handle();
    let net = SnapNet::new(&handle);
    let threads = Arc::new(Mutex::new(HashSet::new()));
    // The threads that ran a step, not the steps that overlap: one thread rules an overlap out in every run, while to make one likely
    // each step had to yield, which on a busy Linux costs up to a time slice each time.
    let step = {
        let threads = threads.clone();
        move || {
            threads.lock().unwrap().insert(thread::current().id());
        }
    };
    let start = Instant::now();
    let timers: Vec<_> = (0..TIMERS)
        .map(|number| {
            let (timer, step) = (handle.clone(), step.clone());
            handle.spawn(async move {
                step();
                timer.sleep(Duration::from_millis(100 + number as u64 % 50)).await;
                step();
            })
        })
        .collect();
    let mut writers = Vec::new();
    let readers: Vec<_> = (0..PAIRS)
        .map(|_| {
            let (mut reader, writer) = pair(&rt, &net);
            writers.push(writer);
            let step = step.clone();
            handle.spawn(async move {
                step();
                let (count, buf) = reader.read(Vec::with_capacity(8)).await;
                step();
                assert_eq!(count.unwrap(), 1);
                buf[0]
            })
        })
        .collect();
    rt.block_on(async {
        for (number, writer) in writers.iter_mut().enumerate() {
            writer.write_all(vec![number as u8]).await.0.unwrap();
        }
        for (number, reader) in readers.into_iter().enumerate() {
            assert_eq!(usize::from(reader.await.unwrap()), number);
        }
        for timer in timers {
            timer.await.unwrap();
        }
    });
    assert_eq!(threads.lock().unwrap().len(), 1, "more than one thread polled tasks");
    // One after the other they would take twenty minutes.
    assert!(start.elapsed() < Duration::from_secs(10), "{:?}", start.elapsed());
}

/// Everything at once on a runtime of the calling thread: only `block_on` runs the tasks.
#[test]
fn a_current_thread_runtime_has_timers_files_and_sockets() {
    let rt = SnapRuntime::current_thread(&config(1)).unwrap();
    let handle = rt.handle();
    let (net, fs, timer) = (SnapNet::new(&handle), SnapFs::new(&handle), handle.clone());
    let here = thread::current().id();
    let threads = rt.block_on(async {
        let listener = net.bind_tcp("127.0.0.1:0".parse().unwrap(), ListenOptions::new()).await.unwrap();
        let addr = listener.local_addr().unwrap();
        let server = handle.spawn(async move {
            let (mut stream, _) = listener.accept().await.unwrap();
            let (count, buf) = stream.read(Vec::with_capacity(16)).await;
            count.unwrap();
            stream.write_all(buf).await.0.unwrap();
            thread::current().id()
        });
        let mut client = net.connect_tcp(addr).await.unwrap();
        client.write_all(b"echo".to_vec()).await.0.unwrap();
        assert_eq!(client.read(Vec::with_capacity(16)).await.1, b"echo");
        let udp = net.bind_udp("127.0.0.1:0".parse().unwrap()).await.unwrap();
        let own = udp.local_addr().unwrap();
        udp.send_to(b"self".to_vec(), &own).await.0.unwrap();
        assert_eq!(udp.recv_from(Vec::with_capacity(16)).await.1, b"self");
        assert!(fs.read(std::env::current_exe().unwrap()).await.unwrap().len() > 1000);
        let mut ticks = timer.interval(Duration::from_millis(5));
        for _ in 0..4 {
            ticks.tick().await;
        }
        HashSet::from([server.await.unwrap(), thread::current().id()])
    });
    assert_eq!(threads, HashSet::from([here]));
}

#[test]
fn tasks_can_use_sockets_and_timers_while_they_flush() {
    let rt = SnapRuntime::new(&config(2)).unwrap();
    let handle = rt.handle();
    let (mut ours, mut theirs) = pair(&rt, &SnapNet::new(&handle));
    let (token, timer) = (handle.shutdown_token(), handle.clone());
    let flushing = handle.spawn(async move {
        token.cancelled().await;
        timer.sleep(Duration::from_millis(20)).await;
        ours.write_all(b"bye".to_vec()).await.0.unwrap();
    });
    let reading = handle.spawn(async move { theirs.read(Vec::with_capacity(8)).await.1 });
    assert_eq!(rt.shutdown(Some(Duration::from_secs(20))), ShutdownResult::Clean);
    rt.block_on(async {
        flushing.await.unwrap();
        assert_eq!(reading.await.unwrap(), b"bye");
    });
}

#[test]
fn after_the_shutdown_timers_panic_and_sockets_fail_instead_of_hanging() {
    let rt = SnapRuntime::new(&config(1)).unwrap();
    let handle = rt.handle();
    let net = SnapNet::new(&handle);
    let (mut ours, _theirs) = pair(&rt, &net);
    assert_eq!(rt.shutdown(None), ShutdownResult::Clean);
    assert!(rt.block_on(ours.read(Vec::with_capacity(8))).0.is_err());
    assert!(rt.block_on(net.bind_udp("127.0.0.1:0".parse().unwrap())).is_err());
    let sleep = handle.sleep(Duration::from_secs(1));
    let slept = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| rt.block_on(sleep)));
    assert!(slept.is_err());
    // One whose time has come needs no timer.
    rt.block_on(handle.sleep(Duration::ZERO));
}

/// `PARITY.md`, N7: macOS reports the second one as "not connected".
#[test]
fn shutting_a_stream_down_twice_is_no_error() {
    let rt = SnapRuntime::new(&config(1)).unwrap();
    let net = SnapNet::new(&rt.handle());
    let (mut client, mut server) = pair(&rt, &net);
    rt.block_on(async {
        client.shutdown().await.unwrap();
        assert_eq!(server.read(Vec::with_capacity(8)).await.0.unwrap(), 0);
        client.shutdown().await.unwrap();
        // Also when the other side is shut down too, or gone.
        server.shutdown().await.unwrap();
        server.shutdown().await.unwrap();
        drop(server);
        client.shutdown().await.unwrap();
    });
    #[cfg(unix)]
    {
        let (client, server) = std::os::unix::net::UnixStream::pair().unwrap();
        let socket = adaptif_gatotkaca_snap_io::Async::new(rt.handle().reactor(), client).unwrap();
        let mut client = adaptif_gatotkaca_snap::net::UnixStream::new(socket);
        drop(server);
        rt.block_on(async {
            client.shutdown().await.unwrap();
            client.shutdown().await.unwrap();
        });
    }
}

#[test]
fn a_sleep_that_never_ends_waits_and_can_be_timed_out() {
    let rt = SnapRuntime::new(&config(1)).unwrap();
    let timer = rt.handle();
    let forever = timer.sleep(Duration::MAX);
    assert!(rt.block_on(timer.timeout(Duration::from_millis(20), forever)).is_err());
    assert_eq!(rt.block_on(timer.timeout(Duration::MAX, async { 1 })).unwrap(), 1);
}

/// A server that always has a connection waiting must let the other tasks of its thread run.
#[test]
fn a_busy_socket_shares_its_thread() {
    let rt = SnapRuntime::new(&config(1)).unwrap();
    let handle = rt.handle();
    let (mut ours, mut theirs) = pair(&rt, &SnapNet::new(&handle));
    // Always readable, always writable: neither ever has to wait.
    let echo = handle.spawn(async move {
        loop {
            if ours.write_all(vec![1; 512]).await.0.is_err() {
                return;
            }
            theirs = match theirs.read(Vec::with_capacity(512)).await.0 {
                Ok(1..) => theirs,
                _ => return,
            };
        }
    });
    let other = handle.spawn(async { 7 });
    assert_eq!(rt.block_on(handle.timeout(Duration::from_secs(20), other)).unwrap().unwrap(), 7);
    adaptif_gatotkaca_snap::contracts::task::TaskHandle::abort(&echo);
}

/// It woke its task at once instead. Whoever polls again for nothing does so on another thread, and may see half of what a third task is
/// about to do: Chrome fell silent for 30 s now and then, since a server's last two frames left in two packets.
#[test]
fn a_timer_that_is_set_to_an_earlier_time_wakes_its_task_then_and_not_before() {
    #[derive(Default)]
    struct Count(AtomicUsize);
    impl Wake for Count {
        fn wake(self: Arc<Self>) {
            self.0.fetch_add(1, Ordering::SeqCst);
        }
    }

    let runtime = SnapRuntime::new(&RuntimeConfig::default()).unwrap();
    let mut deadline = std::pin::pin!(runtime.handle().deadline());
    let count = Arc::new(Count::default());
    let waker = Waker::from(count.clone());
    let cx = &mut Context::from_waker(&waker);

    deadline.as_mut().arm(Duration::from_secs(3600));
    assert!(deadline.as_mut().poll_expired(cx).is_pending());
    deadline.as_mut().arm(Duration::from_secs(1800));
    assert_eq!(count.0.load(Ordering::SeqCst), 0, "the new time is far away too");
    // And without another poll it is the new time that counts.
    deadline.as_mut().arm(Duration::from_millis(20));
    let start = Instant::now();
    while count.0.load(Ordering::SeqCst) == 0 {
        assert!(start.elapsed() < Duration::from_secs(10), "nobody was woken");
        thread::sleep(Duration::from_millis(1));
    }
    assert!(deadline.as_mut().poll_expired(cx).is_ready());
}

/// Remembers the name of the thread it is woken on.
#[derive(Default)]
struct WokenOn(Mutex<Option<String>>);

impl Wake for WokenOn {
    fn wake(self: Arc<Self>) {
        *self.0.lock().unwrap() = thread::current().name().map(String::from);
    }
}

/// Polls `timer` once in a task, and returns the thread that wakes it.
fn who_wakes(rt: &SnapRuntime, mut timer: impl Future + Unpin + Send + 'static) -> String {
    let woken = Arc::new(WokenOn::default());
    let waker = Waker::from(woken.clone());
    let handle = rt.handle();
    rt.block_on(rt.handle().spawn(async move {
        assert!(std::pin::Pin::new(&mut timer).poll(&mut Context::from_waker(&waker)).is_pending());
        // It stays alive in this task, which something else wakes, on the thread that is asked for.
        let start = Instant::now();
        while woken.0.lock().unwrap().is_none() {
            assert!(start.elapsed() < Duration::from_secs(10), "nobody was woken");
            adaptif_gatotkaca_runtime::runtime::GatotkacaRuntimeHandle::yield_now(&handle).await;
        }
        woken.0.lock().unwrap().take().unwrap()
    }))
    .unwrap()
}

/// A timeout is driven by the thread of its task, a sleep by the timer thread, and each can be told otherwise.
#[test]
fn timeouts_are_local_and_sleeps_are_global() {
    let rt = SnapRuntime::new(&config(1)).unwrap();
    let timer = rt.handle();
    let time = Duration::from_millis(10);
    assert_eq!(who_wakes(&rt, timer.sleep(time)), "snap-timer");
    assert!(who_wakes(&rt, timer.sleep(time).with_scope(TimerScope::Local)).starts_with("snap-task"));
    assert!(who_wakes(&rt, timer.timeout(time, std::future::pending::<()>())).starts_with("snap-task"));
    let global = timer.timeout(time, std::future::pending::<()>()).with_scope(TimerScope::Global);
    assert_eq!(who_wakes(&rt, global), "snap-timer");
}

/// The thread that drives the timer blocks: whoever takes its place drives it from then on.
#[test]
fn a_timeout_is_in_time_while_its_thread_blocks_in_place() {
    let rt = SnapRuntime::new(&config(1)).unwrap();
    let handle = rt.handle();
    let (armed, is_armed) = std::sync::mpsc::channel();
    let start = Instant::now();
    let waiting = handle.spawn({
        let timer = handle.clone();
        async move {
            let first_poll = std::future::poll_fn(move |_| {
                let _ = armed.send(());
                std::task::Poll::<()>::Pending
            });
            assert!(timer.timeout(Duration::from_millis(50), first_poll).await.is_err());
            start.elapsed()
        }
    });
    is_armed.recv().unwrap();
    let blocking = handle.spawn({
        let handle = handle.clone();
        async move { handle.block_in_place(|| thread::sleep(Duration::from_secs(2))) }
    });
    let took = rt.block_on(waiting).unwrap();
    assert!((Duration::from_millis(50)..Duration::from_secs(1)).contains(&took), "{took:?}");
    rt.block_on(blocking).unwrap();
}

/// What the interface says of a datagram that does not fit: it is cut to the spare capacity, its rest lost, and without spare capacity it is
/// dropped whole. Windows reports an error where unix cuts it.
#[test]
fn a_datagram_longer_than_the_spare_capacity_is_cut_and_one_without_room_is_dropped() {
    /// A buffer that has contents and no room for more.
    fn full() -> Vec<u8> {
        let buf = Box::<[u8]>::from(*b"kept").into_vec();
        assert_eq!(buf.capacity(), buf.len());
        buf
    }

    let rt = SnapRuntime::new(&config(1)).unwrap();
    let handle = rt.handle();
    let net = SnapNet::new(&handle);
    let any = "127.0.0.1:0".parse().unwrap();
    let long: Vec<u8> = (0..100).collect();
    let test = async {
        let (sender, receiver) = (net.bind_udp(any).await.unwrap(), net.bind_udp(any).await.unwrap());
        let (from, to) = (sender.local_addr().unwrap(), receiver.local_addr().unwrap());
        let send = async |bytes: &[u8]| assert_eq!(sender.send_to(bytes.to_vec(), &to).await.0.unwrap(), bytes.len());

        send(&long).await;
        let (result, buf) = receiver.recv_from(Vec::with_capacity(10)).await;
        assert_eq!((result.unwrap(), &buf[..]), ((10, from), &long[..10]));

        send(&long).await;
        send(b"abc").await;
        let (result, buf) = receiver.recv_from(full()).await;
        assert_eq!((result.unwrap(), &buf[..]), ((0, from), &b"kept"[..]));
        // The next one, and not the rest of the one before.
        let (result, buf) = receiver.recv_from(Vec::with_capacity(10)).await;
        assert_eq!((result.unwrap(), &buf[..]), ((3, from), &b"abc"[..]));

        // The same without the sender's address, which is a call of its own.
        receiver.connect(&from).await.unwrap();
        send(&long).await;
        let (result, buf) = receiver.recv(Vec::with_capacity(10)).await;
        assert_eq!((result.unwrap(), &buf[..]), (10, &long[..10]));
        send(&long).await;
        send(b"abc").await;
        let (result, buf) = receiver.recv(full()).await;
        assert_eq!((result.unwrap(), &buf[..]), (0, &b"kept"[..]));
        let (result, buf) = receiver.recv(Vec::with_capacity(10)).await;
        assert_eq!((result.unwrap(), &buf[..]), (3, &b"abc"[..]));
    };
    rt.block_on(handle.timeout(Duration::from_secs(20), test)).unwrap();
}

task_local! {
    static NAME: String;
}

/// Its content goes without the value then, as in tokio.
#[test]
fn a_scope_may_be_dropped_where_its_value_cannot_be_set() {
    /// Notes what a drop finds.
    struct Looks(Arc<Mutex<Vec<Option<String>>>>);
    impl Drop for Looks {
        fn drop(&mut self) {
            self.0.lock().unwrap().push(NAME.try_with(String::clone));
        }
    }
    thread_local! {
        static LAST: RefCell<Option<Box<dyn std::any::Any>>> = const { RefCell::new(None) };
    }
    let seen = Arc::<Mutex<Vec<_>>>::default();
    let scope = |name: &str| {
        let looks = Looks(seen.clone());
        NAME.scope(name.to_owned(), async move { drop(looks) })
    };
    drop(scope("free"));
    // While the value is looked at.
    let inner = scope("inner");
    NAME.sync_scope("outer".to_owned(), || NAME.with(|_| drop(inner)));
    // By the destructor of a thread-local, after the one of the value is gone. A panic there would abort the process.
    let last = scope("last");
    let ends = thread::spawn(|| {
        LAST.with(|slot| slot.replace(None));
        NAME.sync_scope("first use".to_owned(), || ());
        LAST.with(|slot| slot.replace(Some(Box::new(last))));
    });
    // Unlike the end of a `thread::scope`, this comes after the destructors.
    ends.join().unwrap();
    let seen = seen.lock().unwrap();
    assert_eq!(seen[..2], [Some("free".to_owned()), Some("outer".to_owned())]);
    assert_eq!(seen.len(), 3);
}
