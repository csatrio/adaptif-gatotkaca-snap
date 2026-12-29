//! Sleeps, timeouts, intervals and timed callbacks.
//!
//! Each has a [`TimerScope`]. Those that bound an operation of a socket are local: [`Timeout`] and [`Deadline`] are driven by the thread that
//! polls the task, at no cost to others; while that computes or blocks, the timer thread fires them, some milliseconds late. The others are global: [`Sleep`], [`Interval`] and the timed
//! callbacks are driven by the runtime's timer thread. `with_scope` changes it.

use std::fmt;
use std::future::{Future, poll_fn};
use std::pin::Pin;
use std::task::{Context, Poll, ready};
use std::time::{Duration, Instant};

use adaptif_gatotkaca_runtime::timers::{GatotkacaDeadline, GatotkacaInterval, GatotkacaTimer, GatotkacaTimerTask};
use adaptif_gatotkaca_snap_contracts::task::TaskHandle;
use gk_snap_timer::{Timer, TimerHandle};

pub use gk_snap_timer::TimerScope;

use crate::budget;
use crate::handle::{JoinHandle, SnapHandle};

/// A tick this late is still on time: the schedule goes on as if it had been punctual.
const LATE: Duration = Duration::from_millis(5);

/// Completes at an instant. From [`GatotkacaTimer::sleep`].
#[must_use = "futures do nothing unless polled"]
pub struct Sleep {
    timers: TimerHandle,
    scope: TimerScope,
    /// `None`: so far away that the clock cannot tell it. It never completes.
    when: Option<Instant>,
    /// Made by the first poll that has to wait. The wheel links it where it is, so it is boxed: pinning it in place would need unsafe code.
    /// If it is armed and has not fired, it is set for `when`.
    timer: Option<Pin<Box<Timer>>>,
}

impl Sleep {
    pub(crate) fn new(handle: &SnapHandle, scope: TimerScope, when: Option<Instant>) -> Self {
        Self { timers: handle.executor.timer.handle(), scope, when, timer: None }
    }

    /// Has it driven by the thread that polls it, or by the runtime's timer thread, which is the default.
    pub fn with_scope(mut self, scope: TimerScope) -> Self {
        self.scope = scope;
        self.timer = None;
        self
    }

    /// Completes at `when` instead. `None`: never.
    pub fn reset(&mut self, when: Option<Instant>) {
        self.when = when;
        // Only a timer that somebody waits for: else the next poll sets it. The task is woken at the new time and not before, as in tokio: a
        // poll for nothing would run on another thread, in the middle of what this task or another one is doing.
        if let Some(timer) = &mut self.timer
            && timer.is_armed()
            && !timer.is_elapsed()
        {
            match when {
                Some(when) => timer.as_mut().reset(when),
                None => timer.as_mut().disarm(),
            }
        }
    }

    /// When it completes.
    pub fn deadline(&self) -> Option<Instant> {
        self.when
    }

    /// Whether the time has come.
    pub fn is_elapsed(&self) -> bool {
        self.when.is_some_and(|when| Instant::now() >= when)
    }

    /// Wakes nobody any more, until it is polled again.
    fn disarm(&mut self) {
        if let Some(timer) = &mut self.timer {
            timer.as_mut().disarm();
        }
    }

    /// As `poll`, without taking from the budget.
    pub(crate) fn poll_elapsed(&mut self, cx: &mut Context<'_>) -> Poll<()> {
        let Some(when) = self.when else { return Poll::Pending };
        if Instant::now() >= when {
            self.disarm();
            return Poll::Ready(());
        }
        let timer = self.timer.get_or_insert_with(|| Box::pin(Timer::new(&self.timers, self.scope, when)));
        if !timer.is_armed() || timer.is_elapsed() {
            // It was for an earlier use.
            timer.as_mut().reset(when);
        }
        match timer.as_mut().poll(cx) {
            Poll::Ready(Ok(())) => Poll::Ready(()),
            // Nothing would ever wake the task: say so instead of hanging.
            Poll::Ready(Err(_)) => panic!("a timer was polled after its runtime was shut down"),
            Poll::Pending => Poll::Pending,
        }
    }
}

impl Future for Sleep {
    type Output = ();

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()> {
        ready!(budget::poll_proceed(cx));
        let polled = self.poll_elapsed(cx);
        if polled.is_pending() {
            budget::give_back();
        }
        polled
    }
}

impl fmt::Debug for Sleep {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Sleep").field("scope", &self.scope).field("deadline", &self.when).finish_non_exhaustive()
    }
}

/// The time was up before the future was done.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Elapsed(());

impl Elapsed {
    /// For another front of this runtime.
    #[doc(hidden)]
    pub fn new() -> Self {
        Self(())
    }
}

impl Default for Elapsed {
    fn default() -> Self {
        Self::new()
    }
}

impl fmt::Display for Elapsed {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("deadline has elapsed")
    }
}

impl std::error::Error for Elapsed {}

/// A future with a limit. From [`GatotkacaTimer::timeout`].
///
/// The future is boxed: pinning it in place would need unsafe code.
#[must_use = "futures do nothing unless polled"]
#[derive(Debug)]
pub struct Timeout<F> {
    future: Pin<Box<F>>,
    sleep: Sleep,
}

impl<F: Future> Timeout<F> {
    pub(crate) fn new(sleep: Sleep, future: F) -> Self {
        Self { future: Box::pin(future), sleep }
    }

    /// Has the time measured by the thread that polls it, which is the default, or by the runtime's timer thread.
    pub fn with_scope(mut self, scope: TimerScope) -> Self {
        self.sleep = self.sleep.with_scope(scope);
        self
    }
}

impl<F: Future> Future for Timeout<F> {
    type Output = Result<F::Output, Elapsed>;

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        // The future first: one that is done when the time is up still counts.
        if let Poll::Ready(output) = self.future.as_mut().poll(cx) {
            return Poll::Ready(Ok(output));
        }
        // Outside the budget: a future that uses it up in every poll could not be timed out otherwise.
        self.sleep.poll_elapsed(cx).map(|()| Err(Elapsed(())))
    }
}

/// Ticks at a fixed period. From [`GatotkacaTimer::interval`].
#[derive(Debug)]
pub struct Interval {
    sleep: Sleep,
    period: Duration,
}

impl Interval {
    pub(crate) fn new(handle: &SnapHandle, start: Instant, period: Duration) -> Self {
        assert!(!period.is_zero(), "`period` must be non-zero");
        Self { sleep: Sleep::new(handle, TimerScope::Global, Some(start)), period }
    }

    /// Has it driven by the thread that polls it, or by the runtime's timer thread, which is the default.
    pub fn with_scope(mut self, scope: TimerScope) -> Self {
        self.sleep = self.sleep.with_scope(scope);
        self
    }

    /// Completes at the next tick, with the instant it was due. Ticks that were missed are skipped; the schedule stays.
    pub fn poll_tick(&mut self, cx: &mut Context<'_>) -> Poll<Instant> {
        let due = self.sleep.deadline();
        ready!(Pin::new(&mut self.sleep).poll(cx));
        // A tick completes only if it has an instant: a sleep without one never does.
        let due = due.unwrap_or_else(Instant::now);
        let late = Instant::now().saturating_duration_since(due);
        let next = if late <= LATE {
            due.checked_add(self.period)
        } else {
            // The first one of the schedule that is still to come.
            let into_period = Duration::from_nanos(u64::try_from(late.as_nanos() % self.period.as_nanos()).unwrap_or(0));
            due.checked_add(late).and_then(|now| now.checked_add(self.period - into_period))
        };
        self.sleep.reset(next);
        Poll::Ready(due)
    }
}

impl GatotkacaInterval for Interval {
    fn tick(&mut self) -> impl Future<Output = Instant> + Send + '_ {
        poll_fn(|cx| self.poll_tick(cx))
    }

    fn reset_at(&mut self, deadline: Instant) {
        self.sleep.reset(Some(deadline));
    }

    fn period(&self) -> Duration {
        self.period
    }
}

/// One timer that is armed and disarmed many times. From [`GatotkacaTimer::deadline`].
#[derive(Debug)]
pub struct Deadline {
    sleep: Sleep,
    armed: bool,
}

impl Deadline {
    /// Has it driven by the thread that polls it, which is the default, or by the runtime's timer thread. It is disarmed then.
    pub fn with_scope(mut self, scope: TimerScope) -> Self {
        self.sleep = self.sleep.with_scope(scope);
        self.armed = false;
        self
    }
}

impl GatotkacaDeadline for Deadline {
    fn arm(mut self: Pin<&mut Self>, after: Duration) {
        self.sleep.reset(Instant::now().checked_add(after));
        self.armed = true;
    }

    fn arm_at(mut self: Pin<&mut Self>, deadline: Instant) {
        self.sleep.reset(Some(deadline));
        self.armed = true;
    }

    /// The timer behind it stays in the wheel, and leaves without waking anybody if it is not armed again in time.
    fn disarm(mut self: Pin<&mut Self>) {
        self.armed = false;
        self.sleep.disarm();
    }

    fn is_armed(&self) -> bool {
        self.armed
    }

    fn poll_expired(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()> {
        if self.armed { self.sleep.poll_elapsed(cx) } else { Poll::Pending }
    }
}

/// A callback that waits for its time. From [`GatotkacaTimer::run_after`] and [`GatotkacaTimer::run_every`]. Dropping it cancels the callback.
#[derive(Debug)]
pub struct TimerTask(Option<JoinHandle<()>>);

impl GatotkacaTimerTask for TimerTask {
    fn cancel(&self) {
        if let Some(task) = &self.0 {
            task.abort();
        }
    }

    fn is_finished(&self) -> bool {
        self.0.as_ref().is_none_or(TaskHandle::is_finished)
    }

    fn detach(mut self) {
        self.0 = None;
    }
}

impl Drop for TimerTask {
    fn drop(&mut self) {
        self.cancel();
    }
}

impl GatotkacaTimer for SnapHandle {
    type Sleep = Sleep;
    type Timeout<F: Future> = Timeout<F>;
    type Elapsed = Elapsed;
    type Interval = Interval;
    type TimerTask = TimerTask;
    type Deadline = Deadline;

    fn deadline(&self) -> Deadline {
        Deadline { sleep: Sleep::new(self, TimerScope::Local, None), armed: false }
    }

    fn sleep(&self, duration: Duration) -> Sleep {
        Sleep::new(self, TimerScope::Global, Instant::now().checked_add(duration))
    }

    fn sleep_until(&self, deadline: Instant) -> Sleep {
        Sleep::new(self, TimerScope::Global, Some(deadline))
    }

    fn timeout<F: Future>(&self, duration: Duration, future: F) -> Timeout<F> {
        Timeout::new(self.sleep(duration).with_scope(TimerScope::Local), future)
    }

    fn interval(&self, period: Duration) -> Interval {
        Interval::new(self, Instant::now(), period)
    }

    fn run_after<F>(&self, delay: Duration, callback: F) -> TimerTask
    where
        F: FnOnce() + Send + 'static,
    {
        let sleep = self.sleep(delay);
        TimerTask(Some(self.spawn(async move {
            sleep.await;
            callback();
        })))
    }

    fn run_every<F>(&self, period: Duration, mut callback: F) -> TimerTask
    where
        F: FnMut() + Send + 'static,
    {
        let start = Instant::now().checked_add(period);
        let mut ticks = self.interval(period);
        ticks.sleep.reset(start);
        TimerTask(Some(self.spawn(async move {
            loop {
                ticks.tick().await;
                callback();
            }
        })))
    }
}
