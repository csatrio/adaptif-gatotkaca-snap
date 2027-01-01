//! What the handles of a socket share, and how a call on it waits.

use std::future::{Future, poll_fn};
use std::io;
use std::pin::{Pin, pin};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, OnceLock};
use std::task::{Context, Poll, ready};
use std::time::{Duration, Instant};

use gatotkaca_snap_contracts::error::SnapError;
use gatotkaca_snap_contracts::socket::SocketOptions;
use gatotkaca_snap_core::timer::TimerScope;
use gatotkaca_snap_core::timer::shared::{Timer, TimerHandle};
use gatotkaca_snap_core::{Async, Reactor, Ready, Socket, Stopped, time_limits};

use crate::budget;

/// What a call waits for.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Direction {
    Read,
    Write,
}

/// A socket, and the modes that were set for it.
#[derive(Debug)]
pub(super) struct Shared<T: Socket> {
    pub(super) socket: Async<T>,
    /// Most sockets have none: made by the first call that sets one, and shared with the duplicates of the descriptor.
    modes: OnceLock<Arc<Modes>>,
}

/// What the system notes for an open socket, and so for all its descriptors. It does not look at it for one that does not block.
#[derive(Debug)]
struct Modes {
    /// In nanoseconds, for each [`Direction`]. `u64::MAX`, some 584 years, is no limit.
    limits: [AtomicU64; 2],
    nonblocking: AtomicBool,
}

impl Default for Modes {
    fn default() -> Self {
        Self { limits: [const { AtomicU64::new(u64::MAX) }; 2], nonblocking: AtomicBool::new(false) }
    }
}

impl Modes {
    fn limit(&self, direction: Direction) -> Option<Duration> {
        let limit = self.limits[direction as usize].load(Ordering::Relaxed);
        (limit != u64::MAX).then_some(Duration::from_nanos(limit))
    }

    fn is_nonblocking(&self) -> bool {
        self.nonblocking.load(Ordering::Relaxed)
    }
}

/// When a call ends for want of time. Known from the first time that it has to wait, which is when it begins.
#[derive(Debug, Default)]
struct End(Option<Option<Instant>>);

#[cfg(unix)]
impl End {
    fn is_over(&self) -> bool {
        self.0.flatten().is_some_and(|end| Instant::now() >= end)
    }
}

impl<T: Socket> Shared<T> {
    pub(super) fn new(socket: Async<T>) -> Self {
        Self { socket, modes: OnceLock::new() }
    }

    /// For a socket that was just made with `options`, among which can be limits of time.
    pub(super) fn with_options(socket: Async<T>, options: &SocketOptions) -> io::Result<Arc<Self>> {
        let shared = Self::new(socket);
        if !options.is_empty() {
            shared.adopt_limits()?;
        }
        Ok(Arc::new(shared))
    }

    pub(super) fn into_inner(self) -> T {
        self.socket.into_inner()
    }

    /// The same open socket by another descriptor.
    pub(super) fn duplicate(&self, socket: T) -> io::Result<Self> {
        let modes = self.modes.get_or_init(Arc::default).clone();
        Ok(Self { socket: Async::from_nonblocking(self.socket.reactor(), socket)?, modes: OnceLock::from(modes) })
    }

    pub(super) fn set_nonblocking(&self, nonblocking: bool) {
        if nonblocking || self.modes.get().is_some() {
            self.modes.get_or_init(Arc::default).nonblocking.store(nonblocking, Ordering::Relaxed);
        }
    }

    pub(super) fn set_limit(&self, direction: Direction, limit: Option<Duration>) -> io::Result<()> {
        if limit.is_some() && self.socket.reactor().timers().is_none() {
            return Err(SnapError::NoTimers.into());
        }
        if limit.is_some() || self.modes.get().is_some() {
            let limit = limit.and_then(|limit| u64::try_from(limit.as_nanos()).ok()).unwrap_or(u64::MAX);
            self.modes.get_or_init(Arc::default).limits[direction as usize].store(limit, Ordering::Relaxed);
        }
        Ok(())
    }

    /// Takes over the limits that the system has noted for the socket. Two system calls: only for one that may have some.
    pub(super) fn adopt_limits(&self) -> io::Result<()> {
        let (read, write) = time_limits(self.socket.get_ref())?;
        self.set_limit(Direction::Read, read)?;
        self.set_limit(Direction::Write, write)
    }

    /// Whether a mode was ever set: a connection has those of its listener on some systems.
    pub(super) fn has_modes(&self) -> bool {
        self.modes.get().is_some()
    }

    /// Tries `op`, and again whenever the socket may be ready for it, until it does not say `WouldBlock`, or the limit of time is over. One operation of
    /// the budget.
    pub(super) async fn run<R>(&self, direction: Direction, op: impl FnMut(&T) -> io::Result<R>) -> io::Result<R> {
        self.run_until(&mut End::default(), direction, op).await
    }

    async fn run_until<R>(&self, end: &mut End, direction: Direction, mut op: impl FnMut(&T) -> io::Result<R>) -> io::Result<R> {
        let (mut waiting, mut timer) = (None, None);
        poll_fn(|cx| {
            ready!(budget::poll_proceed(cx));
            let modes = self.modes.get();
            if modes.is_some_and(|modes| modes.is_nonblocking()) {
                return Poll::Ready(op(self.socket.get_ref()));
            }
            let polled = self.poll_with(direction, &mut waiting, cx, &mut op);
            if polled.is_ready() {
                return polled;
            }
            let limit = || modes.and_then(|modes| modes.limit(direction)).and_then(|limit| Instant::now().checked_add(limit));
            if let Some(end) = *end.0.get_or_insert_with(limit)
                && let Poll::Ready(over) = poll_timer(self.socket.reactor(), &mut timer, end, cx)
            {
                // The last try has the error that the system gives, or something that came just now.
                return Poll::Ready(over.and_then(|()| op(self.socket.get_ref())));
            }
            budget::give_back();
            Poll::Pending
        })
        .await
    }

    /// For code that polls, whose limits are its own. Outside the budget.
    pub(super) fn poll_with<R>(
        &self,
        direction: Direction,
        waiting: &mut Option<Ready>,
        cx: &mut Context<'_>,
        op: impl FnMut(&T) -> io::Result<R>,
    ) -> Poll<io::Result<R>> {
        match direction {
            Direction::Read => self.socket.poll_read_with(waiting, cx, op),
            Direction::Write => self.socket.poll_write_with(waiting, cx, op),
        }
    }

    /// As [`run`](Self::run), for a message to a Unix socket. If the peer is full, and this socket is not connected to it, the system calls this one
    /// writable all the same. smol tries again at once then, and so without a pause (`PARITY.md`, N15).
    #[cfg(unix)]
    pub(super) async fn send_message<R>(&self, mut op: impl FnMut(&T) -> io::Result<R>) -> io::Result<R> {
        let (mut end, mut pauses) = (End::default(), Pauses::default());
        loop {
            let mut tried = false;
            let sent = self.run_until(&mut end, Direction::Write, |socket| match op(socket) {
                // It was writable, and still did not fit.
                Err(error) if error.kind() == io::ErrorKind::WouldBlock && std::mem::replace(&mut tried, true) => Ok(None),
                result => result.map(Some),
            });
            if let Some(sent) = sent.await? {
                return Ok(sent);
            }
            if end.is_over() {
                return op(self.socket.get_ref());
            }
            pauses.pause(self.socket.reactor()).await?;
        }
    }
}

fn poll_timer(
    reactor: &Reactor,
    timer: &mut Option<Pin<Box<Timer<TimerHandle>>>>,
    end: Instant,
    cx: &mut Context<'_>,
) -> Poll<io::Result<()>> {
    // Whoever has a limit has timers: `set_limit`.
    let Some(timers) = reactor.timers() else { return Poll::Pending };
    // A timer of the thread that polls it, which serves the socket anyway.
    if let Some(timer) = timer {
        timers.settle(timer.as_mut());
    }
    let timer = timer.get_or_insert_with(|| Box::pin(timers.timer_in(TimerScope::Local, end.into())));
    timer.as_mut().poll(cx).map_err(|_| Stopped.into())
}

/// Runs `future` for no longer than `limit`, or ends with the error `over`.
pub(super) async fn within<R>(
    reactor: &Reactor,
    limit: Option<Duration>,
    over: SnapError,
    future: impl Future<Output = io::Result<R>>,
) -> io::Result<R> {
    let Some(end) = limit.and_then(|limit| Instant::now().checked_add(limit)) else { return future.await };
    let (mut future, mut timer) = (pin!(future), None);
    poll_fn(|cx| {
        if let Poll::Ready(result) = future.as_mut().poll(cx) {
            return Poll::Ready(result);
        }
        poll_timer(reactor, &mut timer, end, cx).map(|ended| Err(ended.err().unwrap_or_else(|| over.into())))
    })
    .await
}

/// For what nothing tells of: waits a little, and longer each time.
#[cfg(unix)]
#[derive(Debug, Default)]
pub(super) struct Pauses(u32);

#[cfg(unix)]
impl Pauses {
    /// 1, 2, 4 and then 8 ms.
    pub(super) async fn pause(&mut self, reactor: &Reactor) -> io::Result<()> {
        let end = Instant::now() + Duration::from_millis(1 << self.0);
        self.0 = (self.0 + 1).min(3);
        if reactor.timers().is_none() {
            // Nothing would end the pause: lets others run, and tries again at once, as smol does.
            budget::YieldNow::default().await;
            return Ok(());
        }
        let mut timer = None;
        poll_fn(|cx| poll_timer(reactor, &mut timer, end, cx)).await
    }
}
