//! What snap promises beyond the interface.
#![allow(clippy::unwrap_used, clippy::expect_used, reason = "in a test, a missing value is the failure")]

use std::cell::RefCell;
use std::collections::HashSet;
use std::future::Future;
use std::num::NonZeroUsize;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll, Wake, Waker};
use std::thread;
use std::time::{Duration, Instant};

use adaptif_gatotkaca_runtime::bytes::{BufMut, Bytes, BytesMut};
use adaptif_gatotkaca_runtime::fs::{GatotkacaFile, GatotkacaFs};
use adaptif_gatotkaca_runtime::net::{
    GatotkacaDatagramSocket, GatotkacaListener, GatotkacaNet, GatotkacaStream, GatotkacaStreamRead, GatotkacaStreamWrite, ListenOptions,
};
use adaptif_gatotkaca_runtime::runtime::ShutdownResult;
use adaptif_gatotkaca_runtime::task_local::GatotkacaTaskLocal;
use adaptif_gatotkaca_runtime::timers::{GatotkacaDeadline, GatotkacaInterval, GatotkacaTimer};
use adaptif_gatotkaca_snap::contracts::task::{Spawn, TaskHandle};
use adaptif_gatotkaca_snap::net::{SocketOptions, UdpSocket};
use adaptif_gatotkaca_snap::timers::TimerScope;
use adaptif_gatotkaca_snap::timers::shared::contracts::{Deadline, TimerDrive, TimerError, Timers};
use adaptif_gatotkaca_snap::timers::shared::{TimerHandle, TimerWheel};
use adaptif_gatotkaca_snap::{RuntimeConfig, SnapFs, SnapHandle, SnapNet, SnapRuntime, task_local};

/// What the interface hands out.
type TcpStream = <SnapNet as GatotkacaNet>::TcpStream;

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
        let mut client = <SnapNet as GatotkacaNet>::UnixStream::new(socket);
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
    echo.abort();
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
fn who_wakes(rt: &SnapRuntime, timer: impl Future + Unpin + Send + 'static) -> String {
    try_who_wakes(rt, timer).expect("a timer that is still to come")
}

/// As [`who_wakes`], again with a new timer if the machine is so busy that the time had come before the first poll.
fn who_wakes_one_of<F: Future + Unpin + Send + 'static>(rt: &SnapRuntime, make: impl Fn() -> F) -> String {
    (0..50).find_map(|_| try_who_wakes(rt, make())).expect("a timer that is still to come")
}

/// `None` if it is ready at once.
fn try_who_wakes(rt: &SnapRuntime, mut timer: impl Future + Unpin + Send + 'static) -> Option<String> {
    let woken = Arc::new(WokenOn::default());
    let waker = Waker::from(woken.clone());
    let handle = rt.handle();
    rt.block_on(rt.handle().spawn(async move {
        if std::pin::Pin::new(&mut timer).poll(&mut Context::from_waker(&waker)).is_ready() {
            return None;
        }
        // It stays alive in this task, which something else wakes, on the thread that is asked for.
        let start = Instant::now();
        while woken.0.lock().unwrap().is_none() {
            assert!(start.elapsed() < Duration::from_secs(10), "nobody was woken");
            adaptif_gatotkaca_runtime::runtime::GatotkacaRuntimeHandle::yield_now(&handle).await;
        }
        woken.0.lock().unwrap().take()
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
    // On a busy machine its thread may be late, and the timer thread steps in: not each time.
    let by_its_thread = |timer: &dyn Fn() -> String| (0..50).any(|_| timer().starts_with("snap-task"));
    assert!(by_its_thread(&|| who_wakes(&rt, timer.sleep(time).with_scope(TimerScope::Local))));
    assert!(by_its_thread(&|| who_wakes(&rt, timer.timeout(time, std::future::pending::<()>()))));
    let global = timer.timeout(time, std::future::pending::<()>()).with_scope(TimerScope::Global);
    assert_eq!(who_wakes(&rt, global), "snap-timer");
}

/// The thread that drives the timers blocks inside of a poll, and waits for one of them: the timer thread steps in, for `timeout` and for the limit of a socket.
#[test]
fn a_timer_fires_for_another_executor_that_blocks_a_worker() {
    fn foreign_block_on<F: Future>(future: F) -> F::Output {
        struct Unpark(std::thread::Thread);
        impl Wake for Unpark {
            fn wake(self: Arc<Self>) {
                self.0.unpark();
            }
        }
        let waker = Waker::from(Arc::new(Unpark(std::thread::current())));
        let mut future = std::pin::pin!(future);
        loop {
            match future.as_mut().poll(&mut Context::from_waker(&waker)) {
                Poll::Ready(output) => return output,
                Poll::Pending => std::thread::park_timeout(Duration::from_secs(10)),
            }
        }
    }
    for workers in [1, 4] {
        let rt = SnapRuntime::new(&config(workers)).unwrap();
        let handle = rt.handle();
        let start = Instant::now();
        rt.block_on(rt.handle().spawn(async move {
            let time = Duration::from_millis(20);
            assert!(foreign_block_on(handle.timeout(time, std::future::pending::<()>())).is_err());
            let socket = UdpSocket::bind(&handle, "127.0.0.1:0", &SocketOptions::new()).unwrap();
            socket.set_read_timeout(Some(time)).unwrap();
            assert_eq!(foreign_block_on(socket.recv(&mut [0; 4])).unwrap_err().kind(), std::io::ErrorKind::WouldBlock);
        }))
        .unwrap();
        // Else it was the limit of `park_timeout` that ended the wait.
        assert!(start.elapsed() < Duration::from_secs(9), "nobody stepped in");
    }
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

/// Runs `test` on a runtime of its own, for 20 seconds at most.
fn within<F: Future<Output = ()>>(test: impl FnOnce(SnapHandle, SnapNet) -> F) {
    let rt = SnapRuntime::new(&config(1)).unwrap();
    let handle = rt.handle();
    let net = SnapNet::new(&handle);
    rt.block_on(handle.timeout(Duration::from_secs(20), test(handle.clone(), net))).unwrap();
}

#[test]
fn a_stream_is_read_into_the_free_room_of_a_buffer() {
    let rt = SnapRuntime::new(&config(1)).unwrap();
    let handle = rt.handle();
    let (mut client, server) = pair(&rt, &SnapNet::new(&handle));
    let test = async {
        let server = server;
        let mut buf = BytesMut::with_capacity(64);
        buf.extend_from_slice(b"old ");
        let place = buf.as_ptr();
        client.write_all(b"first".to_vec()).await.0.unwrap();
        assert_eq!(server.read_buf(&mut buf).await.unwrap(), 5);
        assert_eq!((&buf[..], buf.as_ptr()), (&b"old first"[..], place), "behind what was there, and in the same memory");

        // What was taken out stays as it is, while more comes behind it into the same memory.
        let first = buf.split().freeze();
        client.write_all(b"second".to_vec()).await.0.unwrap();
        assert_eq!(server.read_buf(&mut buf).await.unwrap(), 6);
        assert_eq!((&first[..], &buf[..]), (&b"old first"[..], &b"second"[..]));
        assert_eq!(buf.as_ptr(), place.wrapping_add(first.len()));
        // Once nobody has a part of it, all of it is used again.
        drop(first);
        buf.clear();
        buf.reserve(64);
        assert_eq!(buf.as_ptr(), place);

        // No more than there is room for; the rest waits. A half of the stream does the same.
        let (mut reader, writer) = server.into_split();
        client.write_all(b"0123456789".to_vec()).await.0.unwrap();
        let mut limited = buf.limit(4);
        assert_eq!(reader.read_buf(&mut limited).await.unwrap(), 4);
        let mut slice = [0; 3];
        assert_eq!(reader.read_buf(&mut &mut slice[..]).await.unwrap(), 3);
        assert_eq!((&limited.get_ref()[..], &slice), (&b"0123"[..], b"456"));
        // A `BytesMut` without room makes some, a `Vec` in a call of the interface does not.
        let mut empty = BytesMut::new();
        assert_eq!(reader.read_buf(&mut empty).await.unwrap(), 3);
        assert_eq!(empty, b"789"[..]);
        let (result, full) = reader.read(Vec::new()).await;
        assert_eq!((result.unwrap(), full.capacity()), (0, 0));

        // The end, and an error, leave the buffer as it is.
        client.shutdown().await.unwrap();
        assert_eq!(reader.read_buf(&mut empty).await.unwrap(), 0);
        let (result, kept) = reader.read(Vec::from(empty)).await;
        assert_eq!((result.unwrap(), &kept[..]), (0, &b"789"[..]));
        drop((reader, writer));
    };
    rt.block_on(handle.timeout(Duration::from_secs(20), test)).unwrap();
}

/// What came is in the buffer, or still in the system.
#[test]
fn a_read_that_is_dropped_while_it_waits_loses_nothing() {
    let rt = SnapRuntime::new(&config(1)).unwrap();
    let handle = rt.handle();
    let (mut client, server) = pair(&rt, &SnapNet::new(&handle));
    let test = async {
        let mut buf = BytesMut::from(&b"kept "[..]);
        buf.reserve(32);
        for round in 0..20_u8 {
            assert!(handle.timeout(Duration::from_millis(1), server.read_buf(&mut buf)).await.is_err());
            assert_eq!(buf.len(), 5 + usize::from(round));
            client.write_all(vec![b'a' + round]).await.0.unwrap();
            assert_eq!(server.read_buf(&mut buf).await.unwrap(), 1);
        }
        assert_eq!(buf, b"kept abcdefghijklmnopqrst"[..]);
    };
    rt.block_on(handle.timeout(Duration::from_secs(20), test)).unwrap();
}

#[test]
fn an_error_leaves_the_buffer_as_it_is() {
    within(|_, net| async move {
        // Nobody listens there: a datagram sent to it comes back as an error of the next receive. Not on every system.
        let gone = std::net::UdpSocket::bind("127.0.0.1:0").unwrap().local_addr().unwrap();
        let socket = net.bind_udp("127.0.0.1:0".parse().unwrap()).await.unwrap();
        socket.connect(&gone).await.unwrap();
        if cfg!(target_os = "linux") {
            socket.send(b"?".to_vec()).await.0.unwrap();
            let mut buf = BytesMut::from(&b"kept"[..]);
            buf.reserve(16);
            assert_eq!(socket.recv_buf(&mut buf).await.unwrap_err().kind(), std::io::ErrorKind::ConnectionRefused);
            assert_eq!(buf, b"kept"[..]);
        }
    });
}

#[test]
fn datagrams_are_received_into_a_buffer_one_behind_the_other_with_their_senders() {
    within(|_, net| async move {
        for any in ["127.0.0.1:0", "[::1]:0"] {
            // Without IPv6 on this machine there is nothing to see.
            let Ok(sender) = net.bind_udp(any.parse().unwrap()).await else { continue };
            let receiver = net.bind_udp(any.parse().unwrap()).await.unwrap();
            let (from, to) = (sender.local_addr().unwrap(), receiver.local_addr().unwrap());
            let mut buf = BytesMut::with_capacity(16);
            let data = Bytes::from_static(b"0123456789");
            let (sent, back) = sender.send_bytes_to(data.clone(), &to).await;
            assert_eq!((sent.unwrap(), back.as_ptr()), (10, data.as_ptr()));
            assert_eq!(receiver.recv_buf_from(&mut buf).await.unwrap(), (10, from), "{any}");
            // One that is longer than the room is cut, and its rest is lost.
            sender.send_bytes_to(data.clone(), &to).await.0.unwrap();
            let room = buf.capacity() - buf.len();
            assert_eq!(receiver.recv_buf_from(&mut buf).await.unwrap(), (room, from));
            assert_eq!((&buf[..10], &buf[10..]), (&data[..], &data[..room]));
            // An empty one is no end.
            receiver.connect(&from).await.unwrap();
            sender.connect(&to).await.unwrap();
            buf.clear();
            sender.send_bytes(Bytes::new()).await.0.unwrap();
            sender.send_bytes(data.slice(2..5)).await.0.unwrap();
            assert_eq!(receiver.recv_buf(&mut buf).await.unwrap(), 0);
            assert_eq!(receiver.recv_buf(&mut buf).await.unwrap(), 3);
            assert_eq!(buf, b"234"[..]);
        }
    });
}

#[cfg(unix)]
#[test]
fn a_unix_datagram_is_received_into_a_buffer_with_its_sender() {
    within(|_, net| async move {
        let folder = std::env::temp_dir();
        let name = |end: &str| folder.join(format!("snap-{}-{end}", std::process::id()));
        let (one, two) = (name("one"), name("two"));
        let bind = async |path| net.bind_unix_datagram(&std::os::unix::net::SocketAddr::from_pathname(path).unwrap()).await.unwrap();
        let (sender, receiver) = (bind(&one).await, bind(&two).await);
        let mut buf = BytesMut::from(&b"kept "[..]);
        buf.reserve(16);
        let to = receiver.local_addr().unwrap();
        sender.send_bytes_to(Bytes::from_static(b"one"), &to).await.0.unwrap();
        let (len, from) = receiver.recv_buf_from(&mut buf).await.unwrap();
        assert_eq!((len, from.as_pathname()), (3, Some(&*one)));
        sender.connect(&to).await.unwrap();
        sender.send_bytes(Bytes::from_static(b" two")).await.0.unwrap();
        assert_eq!(receiver.recv_buf(&mut buf).await.unwrap(), 4);
        assert_eq!(buf, b"kept one two"[..]);
        for path in [one, two] {
            std::fs::remove_file(path).unwrap();
        }
    });
}

#[test]
fn a_file_is_read_into_a_buffer() {
    let path = std::env::temp_dir().join(format!("snap-{}-buffer", std::process::id()));
    std::fs::write(&path, b"0123456789").unwrap();
    let of = path.clone();
    within(|handle, _| async move {
        let mut file = SnapFs::new(&handle).open(&of).await.unwrap();
        let mut buf = BytesMut::with_capacity(64);
        buf.extend_from_slice(b"old ");
        let place = buf.as_ptr();
        let (result, buf) = file.read_buf(buf).await;
        assert_eq!((result.unwrap(), &buf[..], buf.as_ptr()), (10, &b"old 0123456789"[..], place));
        let (result, buf) = file.read_buf(buf).await;
        assert_eq!((result.unwrap(), buf.len()), (0, 14), "the end");
        let (result, buf) = file.read_buf_at(buf, 7).await;
        assert_eq!((result.unwrap(), &buf[..]), (3, &b"old 0123456789789"[..]));

        // Exactly what was asked for, less only at the end, and nothing past it.
        for (len, offset, expected) in [(4, 3, "3456"), (0, 3, ""), (100, 8, "89"), (5, 10, ""), (5, 99, "")] {
            assert_eq!(file.read_bytes_at(len, offset).await.unwrap(), expected.as_bytes(), "{len} at {offset}");
        }
        assert_eq!(file.read_bytes_at(2, u64::MAX).await.unwrap_err().kind(), std::io::ErrorKind::InvalidInput);

        // The interface's calls make no room in a full buffer, and forget what a read that failed had found.
        let full = || Vec::from(Box::<[u8]>::from(*b"kept"));
        let (result, back) = file.read_at(full(), 0).await;
        assert_eq!((result.unwrap(), back.capacity()), (0, 4));
        let mut large = full();
        large.reserve_exact(50);
        let (result, back) = file.read_exact_at(large, 5).await;
        assert_eq!((result.unwrap_err().kind(), &back[..]), (std::io::ErrorKind::UnexpectedEof, &b"kept"[..]));
    });
    std::fs::remove_file(path).unwrap();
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

/// Another runtime's timers: a wheel of the shared crate, and a thread that is its engine.
struct OtherEngine {
    wheel: TimerHandle,
    stop: Arc<AtomicBool>,
    thread: Option<std::thread::JoinHandle<()>>,
}

impl OtherEngine {
    fn start() -> Self {
        struct Unpark(std::thread::Thread);
        impl Wake for Unpark {
            fn wake(self: Arc<Self>) {
                self.0.unpark();
            }
        }
        let wheel = TimerWheel::new(Instant::now());
        let (handle, stop) = (wheel.handle(), Arc::new(AtomicBool::new(false)));
        let stopped = stop.clone();
        let run = move || {
            let waker = Waker::from(Arc::new(Unpark(std::thread::current())));
            while !stopped.load(Ordering::SeqCst) {
                match wheel.poll_timers(Instant::now(), &waker).unwrap() {
                    Some(next) => std::thread::park_timeout(next.saturating_duration_since(Instant::now())),
                    None => std::thread::park(),
                }
            }
        };
        let thread = std::thread::Builder::new().name("other-engine".into()).spawn(run).unwrap();
        Self { wheel: handle, stop, thread: Some(thread) }
    }
}

impl Drop for OtherEngine {
    fn drop(&mut self) {
        self.stop.store(true, Ordering::SeqCst);
        let thread = self.thread.take().unwrap();
        thread.thread().unpark();
        thread.join().unwrap();
    }
}

/// Every timer of snap's can wait in the wheel of another runtime, and goes back to ours.
#[test]
fn timers_of_snap_wait_in_the_wheel_of_another_runtime() {
    let rt = SnapRuntime::new(&config(1)).unwrap();
    let (handle, other) = (rt.handle(), OtherEngine::start());
    let time = Duration::from_millis(10);
    let wheel = || other.wheel.clone();
    let there = "other-engine";
    assert_eq!(who_wakes_one_of(&rt, || handle.sleep(time).with_wheel(wheel())), there);
    assert_eq!(who_wakes_one_of(&rt, || handle.sleep(time).with_scope(TimerScope::Local).with_wheel(wheel())), there);
    assert_eq!(who_wakes_one_of(&rt, || handle.timeout(time, std::future::pending::<()>()).with_wheel(wheel())), there);
    assert_eq!(who_wakes_one_of(&rt, || handle.sleep(time).with_wheel(wheel()).with_scope(TimerScope::Global)), "snap-timer");
    let second_tick = || {
        let mut ticks = handle.interval(time).with_wheel(wheel());
        // The first one is at once.
        rt.block_on(ticks.tick());
        Box::pin(async move { ticks.tick().await })
    };
    assert_eq!(who_wakes_one_of(&rt, second_tick), there);
    let armed = || {
        let mut deadline = Box::pin(handle.deadline().with_wheel(wheel()));
        deadline.as_mut().arm(time);
        std::future::poll_fn(move |cx| deadline.as_mut().poll_expired(cx))
    };
    assert_eq!(who_wakes_one_of(&rt, armed), there);
}

/// A timer of the shared crate, made by who knows nothing of snap, waits in snap's wheel, moves between the runtimes and back, and hears of the end.
#[test]
fn timers_of_another_runtime_wait_in_the_wheel_of_snap() {
    let rt = SnapRuntime::new(&config(1)).unwrap();
    let other = OtherEngine::start();
    let after = |millis| Deadline::after(Duration::from_millis(millis));
    let ours = rt.handle().timer_wheel().clone();
    assert_eq!(who_wakes_one_of(&rt, || Box::pin(ours.timer(after(10)))), "snap-timer");

    // On a thread of nobody's, with a waker of its own.
    let (sender, receiver) = std::sync::mpsc::channel();
    let woken = Waker::from(Arc::new(Told(sender)));
    let mut cx = Context::from_waker(&woken);
    let mut timer = Box::pin(ours.timer(after(60_000)));
    assert!(timer.as_mut().poll(&mut cx).is_pending());
    timer.as_mut().move_to(other.wheel.clone());
    timer.as_mut().reset(after(10));
    assert_eq!(receiver.recv_timeout(Duration::from_secs(10)).unwrap(), "other-engine");
    timer.as_mut().move_to(ours);
    timer.as_mut().reset(after(10));
    if timer.as_mut().poll(&mut cx).is_pending() {
        assert_eq!(receiver.recv_timeout(Duration::from_secs(10)).unwrap(), "snap-timer");
    }
    assert_eq!(timer.as_mut().poll(&mut cx), Poll::Ready(Ok(())));

    timer.as_mut().reset(Deadline::Never);
    assert!(timer.as_mut().poll(&mut cx).is_pending());
    drop(rt);
    receiver.recv_timeout(Duration::from_secs(10)).unwrap();
    assert_eq!(timer.as_mut().poll(&mut cx), Poll::Ready(Err(TimerError::Stopped)));
}

/// Tells which thread woke it.
struct Told(std::sync::mpsc::Sender<String>);

impl Wake for Told {
    fn wake(self: Arc<Self>) {
        self.0.send(std::thread::current().name().unwrap_or_default().into()).unwrap();
    }
}
