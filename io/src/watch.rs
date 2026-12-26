//! Who looks at a reactor while its own thread runs tasks.
//!
//! A thread that polls a task for long does not look at its reactor, and no other thread sleeps in that poller. So that the sockets and
//! timers there do not wait for it, another thread is told. How, depends on the system, and each way has its file, with the same items:
//!
//! - [`watch`]: what each of the reactors of a runtime needs for it.
//! - [`Watched`], of one reactor: `on_busy` when its thread begins to run tasks, `on_idle` before that thread sleeps, which may limit
//!   the sleep, `wait` for the sleep itself, `after_look` and `look` for the thread's own look between tasks, `notify` to end the
//!   sleep, and `watches_timers`: whether a timer that another thread sets there has to go to the kernel.
//! - [`KernelTimer`]: the first timer of a watched reactor, where the system can report it like an event.
//!
//! `nested.rs`: with epoll and kqueue the poller of a reactor whose thread stays busy is itself watched by the poller another thread
//! sleeps in. Nothing ticks. `sentry.rs`, everywhere else: one sleeping thread at a time wakes every millisecond while another
//! reactor is busy.

#[cfg(all(
    not(snap_sentry),
    any(
        target_os = "linux",
        target_os = "android",
        target_vendor = "apple",
        target_os = "freebsd",
        target_os = "dragonfly",
        target_os = "netbsd",
        target_os = "openbsd"
    )
))]
#[path = "watch/nested.rs"]
mod imp;

#[cfg(not(all(
    not(snap_sentry),
    any(
        target_os = "linux",
        target_os = "android",
        target_vendor = "apple",
        target_os = "freebsd",
        target_os = "dragonfly",
        target_os = "netbsd",
        target_os = "openbsd"
    )
)))]
#[path = "watch/sentry.rs"]
mod imp;

pub(crate) use imp::{KernelTimer, Watched, watch};
