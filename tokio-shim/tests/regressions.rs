//! Bugs that hunts have found, here or in `adaptif-gatotkaca-tokio-shim`. Each has a limit of time, so that a hang is a failure. The same file passes on the
//! real tokio 1.55.1, the ignored one included.

#![cfg(all(feature = "io-util", feature = "net", feature = "rt-multi-thread", feature = "sync", feature = "time"))]
#![allow(clippy::unwrap_used, reason = "in a test, a missing value is the failure")]

use std::future::{pending, poll_fn};
use std::io::ErrorKind;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::pin::{Pin, pin};
use std::sync::atomic::{AtomicUsize, Ordering::SeqCst};
use std::sync::{Arc, mpsc as std_mpsc};
use std::task::{Context, Poll, Wake, Waker};
use std::time::Duration;

use tokio::io::Interest;
use tokio::net::{TcpSocket, TcpStream, UdpSocket};
use tokio::runtime::{Builder, LocalOptions, LocalRuntime, Runtime};
use tokio::sync::{Mutex, Semaphore, mpsc, oneshot};
use tokio::task::{JoinSet, block_in_place, coop, spawn_local};

/// Fails if `test` takes longer than `seconds`. Its thread is left behind then.
fn within<R: Send + 'static>(seconds: u64, test: impl FnOnce() -> R + Send + 'static) -> R {
    let (done, ended) = std_mpsc::channel();
    let thread = std::thread::spawn(move || done.send(test()).unwrap());
    match ended.recv_timeout(Duration::from_secs(seconds)) {
        Ok(result) => result,
        Err(std_mpsc::RecvTimeoutError::Timeout) => panic!("still not done after {seconds} s"),
        Err(std_mpsc::RecvTimeoutError::Disconnected) => std::panic::resume_unwind(thread.join().unwrap_err()),
    }
}

#[derive(Default)]
struct Wakes(AtomicUsize);

impl Wake for Wakes {
    fn wake(self: Arc<Self>) {
        self.0.fetch_add(1, SeqCst);
    }
}

fn poll_with<F: Future>(future: Pin<&mut F>, wakes: &Arc<Wakes>) -> Poll<F::Output> {
    future.poll(&mut Context::from_waker(&Waker::from(wakes.clone())))
}

/// As `futures::executor::block_on`: an executor that knows nothing of tokio.
fn foreign_block_on<F: Future>(future: F) -> F::Output {
    struct Unpark(std::thread::Thread);
    impl Wake for Unpark {
        fn wake(self: Arc<Self>) {
            self.0.unpark();
        }
    }
    let waker = Waker::from(Arc::new(Unpark(std::thread::current())));
    let mut future = pin!(future);
    loop {
        match future.as_mut().poll(&mut Context::from_waker(&waker)) {
            Poll::Ready(output) => return output,
            Poll::Pending => std::thread::park(),
        }
    }
}

async fn use_up_the_budget() {
    poll_fn(|cx| {
        while coop::has_budget_remaining() {
            match coop::poll_proceed(cx) {
                Poll::Ready(unit) => unit.made_progress(),
                Poll::Pending => break,
            }
        }
        Poll::Ready(())
    })
    .await;
}

// ===== budget =====

#[test]
fn in_place_a_foreign_executor_is_not_held_to_the_budget_of_the_task() {
    let sum = within(5, || {
        Runtime::new().unwrap().block_on(async {
            let (sender, mut receiver) = mpsc::unbounded_channel();
            (0..500).for_each(|n| sender.send(n).unwrap());
            drop(sender);
            let work = async move {
                block_in_place(|| {
                    foreign_block_on(async {
                        let mut sum = 0;
                        while let Some(n) = receiver.recv().await {
                            sum += n;
                        }
                        sum
                    })
                })
            };
            tokio::spawn(work).await.unwrap()
        })
    });
    assert_eq!(sum, 500 * 499 / 2);
}

#[test]
fn in_place_a_lock_is_taken_also_when_the_budget_is_used_up() {
    let value = within(5, || {
        Runtime::new().unwrap().block_on(async {
            tokio::spawn(async {
                let lock = Mutex::new(7);
                use_up_the_budget().await;
                block_in_place(|| *lock.blocking_lock())
            })
            .await
            .unwrap()
        })
    });
    assert_eq!(value, 7);
}

#[test]
fn in_place_in_block_on_a_foreign_executor_is_not_held_to_the_budget() {
    within(5, || {
        Runtime::new().unwrap().block_on(async {
            use_up_the_budget().await;
            block_in_place(|| foreign_block_on(async { Semaphore::new(1).acquire().await.map(drop).unwrap() }));
        });
    });
}

// ===== channels =====

#[test]
fn a_value_sent_after_the_receiver_is_gone_comes_back() {
    let (sender, mut receiver) = mpsc::channel(1);
    sender.try_send(1).unwrap();
    let wakes = Arc::<Wakes>::default();
    let mut second = pin!(sender.send(2));
    assert!(poll_with(second.as_mut(), &wakes).is_pending());
    assert_eq!(receiver.try_recv(), Ok(1));
    assert_eq!(wakes.0.load(SeqCst), 1, "it has room now");
    drop(receiver);
    match poll_with(second.as_mut(), &wakes) {
        Poll::Ready(result) => assert_eq!(result.unwrap_err().0, 2),
        Poll::Pending => panic!("nothing more will happen"),
    }
}

/// As above, but it was polled in between by a task without a budget.
#[test]
fn a_value_whose_sender_had_no_budget_comes_back_from_a_receiver_that_is_gone() {
    within(5, || {
        Runtime::new().unwrap().block_on(async {
            let (sender, mut receiver) = mpsc::channel(1);
            sender.try_send(1).unwrap();
            let wakes = Arc::<Wakes>::default();
            let mut second = pin!(sender.send(2));
            assert!(poll_with(second.as_mut(), &wakes).is_pending());
            assert_eq!(receiver.try_recv(), Ok(1));
            use_up_the_budget().await;
            assert!(poll_with(second.as_mut(), &wakes).is_pending(), "no budget");
            drop(receiver);
            tokio::task::yield_now().await;
            assert!(matches!(poll_with(second.as_mut(), &wakes), Poll::Ready(Err(mpsc::error::SendError(2)))));
        });
    });
}

#[test]
fn a_closed_semaphore_refuses_whoever_waited_for_it_and_was_just_served() {
    let semaphore = Semaphore::new(0);
    let wakes = Arc::<Wakes>::default();
    let mut waits = Box::pin(semaphore.acquire());
    assert!(poll_with(waits.as_mut(), &wakes).is_pending());
    semaphore.add_permits(1);
    semaphore.close();
    assert!(matches!(poll_with(waits.as_mut(), &wakes), Poll::Ready(Err(_))));
    drop(waits);
    assert_eq!(semaphore.available_permits(), 1);
}

// ===== tasks =====

#[test]
fn tasks_of_two_runtimes_have_different_ids() {
    let (one, two) = (Runtime::new().unwrap(), Runtime::new().unwrap());
    let mut set = JoinSet::new();
    let ids = [set.spawn_on(pending::<()>(), one.handle()).id(), set.spawn_on(pending::<()>(), two.handle()).id()];
    assert_ne!(ids[0], ids[1]);
}

#[test]
fn a_lock_is_not_waited_for_in_the_block_on_that_runs_its_holder() {
    let refused = within(5, || {
        Builder::new_current_thread().enable_all().build().unwrap().block_on(async {
            let lock = Arc::new(Mutex::new(()));
            let (locked, is_locked) = oneshot::channel();
            let theirs = lock.clone();
            tokio::spawn(async move {
                let _guard = theirs.lock().await;
                locked.send(()).unwrap();
                tokio::time::sleep(Duration::from_millis(10)).await;
            });
            is_locked.await.unwrap();
            catch_unwind(AssertUnwindSafe(|| drop(lock.blocking_lock()))).is_err()
        })
    });
    assert!(refused, "tokio panics: the thread drives asynchronous tasks");
}

#[test]
fn block_in_place_is_refused_in_the_block_on_of_a_runtime_of_one_thread() {
    let runtime = Builder::new_current_thread().enable_all().build().unwrap();
    assert!(runtime.block_on(async { catch_unwind(|| block_in_place(|| ())) }).is_err());
}

/// The one who spawns gets the panic, and the runtime on the other thread goes on.
#[test]
fn a_local_task_is_refused_on_a_thread_that_only_entered_the_runtime() {
    let (refused, runs_on) = within(5, || {
        let runtime = Builder::new_current_thread().enable_all().build_local(LocalOptions::default()).unwrap();
        let handle = runtime.handle().clone();
        let other = std::thread::spawn(move || {
            let _guard = handle.enter();
            catch_unwind(|| drop(spawn_local(async {}))).is_err()
        });
        let refused = other.join().unwrap();
        let runs_on = catch_unwind(AssertUnwindSafe(|| {
            runtime.block_on(async { tokio::time::sleep(Duration::from_millis(20)).await });
        }));
        (refused, runs_on.is_ok())
    });
    assert_eq!((refused, runs_on), (true, true), "(refused at once, the runtime goes on)");
}

/// The thread that made it need not be in `block_on`.
#[test]
fn a_local_task_is_taken_from_the_thread_that_made_the_runtime() {
    within(5, || {
        let runtime = LocalRuntime::new().unwrap();
        let task = {
            let _guard = runtime.handle().enter();
            spawn_local(async { std::rc::Rc::new(7) })
        };
        assert_eq!(*runtime.block_on(task).unwrap(), 7);
    });
}

/// It is `Send`, so another thread could drop it with the task.
#[test]
fn a_local_task_is_refused_on_a_runtime_that_is_not_local() {
    let runtime = Builder::new_current_thread().enable_all().build().unwrap();
    assert!(runtime.block_on(async { catch_unwind(|| drop(spawn_local(async {}))) }).is_err());
}

#[test]
fn in_place_a_timeout_ends_the_wait_of_a_foreign_executor() {
    within(5, || {
        Runtime::new().unwrap().block_on(async {
            let wait = || foreign_block_on(tokio::time::timeout(Duration::from_millis(50), pending::<()>())).unwrap_err();
            tokio::spawn(async move { block_in_place(wait) }).await.unwrap();
        });
    });
}

/// The thread of a worker that blocks is not the only one that drives timers in tokio. Here it is, for a `timeout`.
#[test]
#[ignore = "waits for ever, as a local timer needs its thread (docs/QA.md, R96); `in_place_a_timeout_...` is the way out"]
fn a_timeout_ends_the_wait_of_a_foreign_executor_on_a_worker() {
    within(5, || {
        let runtime = Builder::new_multi_thread().worker_threads(4).enable_all().build().unwrap();
        runtime.block_on(async {
            tokio::spawn(async { foreign_block_on(tokio::time::timeout(Duration::from_millis(50), pending::<()>())).unwrap_err() })
                .await
                .unwrap();
        });
    });
}

/// Without another poll: the task is woken at the new time.
#[test]
fn a_sleep_that_is_set_to_an_earlier_time_wakes_its_task_then() {
    within(5, || {
        Runtime::new().unwrap().block_on(async {
            let wakes = Arc::<Wakes>::default();
            let mut sleep = pin!(tokio::time::sleep(Duration::from_secs(100)));
            assert!(poll_with(sleep.as_mut(), &wakes).is_pending());
            sleep.as_mut().reset(tokio::time::Instant::now() + Duration::from_millis(10));
            while wakes.0.load(SeqCst) == 0 {
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
            assert!(poll_with(sleep.as_mut(), &wakes).is_ready());
        });
    });
}

// ===== sockets =====

#[cfg(unix)]
fn receive(socket: &UdpSocket) -> std::io::Result<usize> {
    let same = std::os::fd::AsFd::as_fd(socket).try_clone_to_owned().map(std::net::UdpSocket::from).unwrap();
    socket.try_io(Interest::READABLE, || same.recv(&mut [0; 16]))
}

/// Nobody waits: readiness comes back by itself.
#[cfg(unix)]
#[test]
fn a_datagram_is_found_by_trying_again_and_again() {
    within(5, || {
        Runtime::new().unwrap().block_on(async {
            let (left, right) = (UdpSocket::bind("127.0.0.1:0").await.unwrap(), UdpSocket::bind("127.0.0.1:0").await.unwrap());
            assert_eq!(receive(&left).unwrap_err().kind(), ErrorKind::WouldBlock);
            right.send_to(b"abc", left.local_addr().unwrap()).await.unwrap();
            for _ in 0..200 {
                match receive(&left) {
                    Err(error) if error.kind() == ErrorKind::WouldBlock => tokio::time::sleep(Duration::from_millis(5)).await,
                    received => return assert_eq!(received.unwrap(), 3),
                }
            }
            panic!("the datagram is there for a second, and `try_io` does not look");
        });
    });
}

/// The first of a burst is awaited, the rest is taken without waiting.
#[cfg(unix)]
#[test]
fn the_rest_of_a_burst_is_there_after_the_first_was_awaited() {
    within(5, || {
        Runtime::new().unwrap().block_on(async {
            let (left, right) = (UdpSocket::bind("127.0.0.1:0").await.unwrap(), UdpSocket::bind("127.0.0.1:0").await.unwrap());
            let to = left.local_addr().unwrap();
            let sends = async {
                tokio::time::sleep(Duration::from_millis(50)).await;
                for _ in 0..3 {
                    right.send_to(b"abc", to).await.unwrap();
                }
            };
            let mut buf = [0; 16];
            let (received, ()) = tokio::join!(left.recv(&mut buf), sends);
            assert_eq!(received.unwrap(), 3);
            assert_eq!([receive(&left).unwrap(), receive(&left).unwrap()], [3, 3]);
        });
    });
}

/// Linux hands the option of a listener on to its connections.
#[cfg(target_os = "linux")]
#[test]
fn a_listener_has_the_nodelay_that_its_socket_was_given() {
    within(5, || {
        Runtime::new().unwrap().block_on(async {
            let socket = TcpSocket::new_v4().unwrap();
            socket.set_reuseaddr(true).unwrap();
            socket.set_nodelay(true).unwrap();
            socket.bind("127.0.0.1:0".parse().unwrap()).unwrap();
            let listener = socket.listen(16).unwrap();
            let _client = TcpStream::connect(listener.local_addr().unwrap()).await.unwrap();
            assert!(listener.accept().await.unwrap().0.nodelay().unwrap());
        });
    });
}

// ===== races =====

/// Senders that give up at any point, and a receiver that closes in the middle: what was sent with `Ok` arrives, and the end comes.
#[test]
fn a_channel_that_is_closed_in_the_middle_loses_nothing_and_ends() {
    within(60, || {
        let runtime = Builder::new_multi_thread().worker_threads(4).enable_all().build().unwrap();
        runtime.block_on(async {
            for round in 0..3000_u32 {
                let (sender, mut receiver) = mpsc::channel(2);
                let sent = Arc::new(AtomicUsize::new(0));
                let mut senders = JoinSet::new();
                for id in 0..4_u32 {
                    let (sender, sent) = (sender.clone(), sent.clone());
                    senders.spawn(async move {
                        for n in 0..20_u32 {
                            if (n + id + round) % 3 == 0 {
                                let mut gives_up = Box::pin(sender.clone().reserve_owned());
                                if poll_fn(|cx| Poll::Ready(gives_up.as_mut().poll(cx).is_pending())).await {
                                    tokio::task::yield_now().await;
                                }
                            } else if sender.send(n).await.is_ok() {
                                sent.fetch_add(1, SeqCst);
                            }
                        }
                    });
                }
                drop(sender);
                let mut received = 0;
                while receiver.recv().await.is_some() {
                    received += 1;
                    if received == round % 30 {
                        receiver.close();
                    }
                }
                // A send is counted after it was received, maybe.
                senders.join_all().await;
                assert_eq!(received as usize, sent.load(SeqCst), "round {round}");
            }
        });
    });
}

#[test]
fn permits_are_neither_lost_nor_doubled_when_waits_are_given_up() {
    within(60, || {
        let runtime = Builder::new_multi_thread().worker_threads(4).enable_all().build().unwrap();
        runtime.block_on(async {
            for _ in 0..200 {
                let semaphore = Arc::new(Semaphore::new(5));
                let mut set = JoinSet::new();
                for id in 0..8_u32 {
                    let semaphore = semaphore.clone();
                    set.spawn(async move {
                        for n in 0..50_u32 {
                            let mut wait = Box::pin(semaphore.acquire_many(1 + (n + id) % 5));
                            let first = poll_fn(|cx| Poll::Ready(wait.as_mut().poll(cx))).await;
                            if first.is_pending() && n % 2 == 0 {
                                tokio::task::yield_now().await;
                                continue;
                            }
                            let permit = match first {
                                Poll::Ready(permit) => permit.unwrap(),
                                Poll::Pending => wait.await.unwrap(),
                            };
                            tokio::task::yield_now().await;
                            drop(permit);
                        }
                    });
                }
                while let Some(end) = set.join_next().await {
                    end.unwrap();
                }
                assert_eq!(semaphore.available_permits(), 5);
            }
        });
    });
}

#[test]
fn a_join_set_gives_each_task_once_whatever_is_aborted() {
    within(60, || {
        let runtime = Builder::new_multi_thread().worker_threads(4).enable_all().build().unwrap();
        runtime.block_on(async {
            for round in 0..500_usize {
                let mut set = JoinSet::new();
                let handles: Vec<_> = (0..40_usize)
                    .map(|n| {
                        set.spawn(async move {
                            for _ in 0..n % 4 {
                                tokio::task::yield_now().await;
                            }
                            n
                        })
                    })
                    .collect();
                let aborts = tokio::spawn(async move { handles.iter().skip(round % 7).step_by(3).for_each(|handle| handle.abort()) });
                let (mut seen, mut ends) = (std::collections::HashSet::new(), 0);
                while let Some(end) = set.join_next_with_id().await {
                    let id = end.map_or_else(|error| error.id(), |(id, _)| id);
                    assert!(seen.insert(id), "twice");
                    ends += 1;
                }
                assert_eq!(ends, 40);
                aborts.await.unwrap();
            }
        });
    });
}
