//! The state word of a set of workers, after tokio's idle-worker tracking
//! (`tokio/src/runtime/scheduler/multi_thread/idle.rs`, MIT, Copyright (c) Tokio Contributors),
//! extended with a live-thread count (the blocking pool grows and shrinks) and a shutdown bit.
//!
//! One `AtomicU64`: `searching | unparked << 16 | live << 32 | shutdown << 63`.
//!
//! - `live`: worker threads that exist (or are being started).
//! - `unparked`: live workers not counted as sleeping (running a job, searching, or about to
//!   park). `live - unparked` is the number of workers counted as sleeping.
//! - `searching`: workers looking for a job. While one searches, a producer does not wake anyone:
//!   the searcher will find the job, and when the last searcher finds one it wakes the next
//!   worker if more are queued.

/// One searching worker.
pub const SEARCH_ONE: u64 = 1;
/// One unparked worker.
pub const UNPARK_ONE: u64 = 1 << 16;
/// One live worker.
pub const LIVE_ONE: u64 = 1 << 32;
/// The workers are shutting down.
pub const SHUTDOWN: u64 = 1 << 63;

/// The mask of one count.
pub const FIELD: u64 = 0xffff;

/// Most worker threads the word can count (each count must fit its 16-bit field).
pub const MAX_THREADS: usize = 0x7fff;

/// A value of the state word.
#[derive(Clone, Copy, PartialEq, Eq)]
pub struct State(pub u64);

impl State {
    /// Workers looking for a job.
    #[inline]
    pub fn searching(self) -> usize {
        (self.0 & FIELD) as usize
    }

    /// Live workers not counted as sleeping.
    #[inline]
    pub fn unparked(self) -> usize {
        ((self.0 >> 16) & FIELD) as usize
    }

    /// Worker threads that exist, or are being started.
    #[inline]
    pub fn live(self) -> usize {
        ((self.0 >> 32) & FIELD) as usize
    }

    /// Workers counted as sleeping. Saturating: `unparked` passes `live` for a moment when a
    /// shutdown's sweep counts a worker that a waker counted too, or one that had just left the
    /// live count on keep-alive.
    #[inline]
    pub fn sleeping(self) -> usize {
        self.live().saturating_sub(self.unparked())
    }

    /// Whether the shutdown bit is set.
    #[inline]
    pub fn is_shutdown(self) -> bool {
        self.0 & SHUTDOWN != 0
    }

    /// A producer that just pushed should wake a sleeper: nobody searches and someone sleeps.
    #[inline]
    pub fn should_wake(self) -> bool {
        !self.is_shutdown() && self.searching() == 0 && self.unparked() < self.live()
    }

    /// No worker would take a job pushed now: nobody searches, nobody sleeps. A pool that always
    /// keeps a spare worker below its limit reads it as a thread start that failed.
    #[inline]
    pub fn lacks_spare(self) -> bool {
        !self.is_shutdown() && self.searching() == 0 && self.unparked() >= self.live()
    }
}

impl std::fmt::Debug for State {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("State")
            .field("live", &self.live())
            .field("unparked", &self.unparked())
            .field("searching", &self.searching())
            .field("shutdown", &self.is_shutdown())
            .finish()
    }
}
