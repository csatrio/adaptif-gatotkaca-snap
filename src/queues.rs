//! Where ready tasks wait, and which workers sleep.
//!
//! As in `adaptif-gatotkaca-threadpool`, each worker has a lane of its own and the others steal from it; here a lane also belongs to the
//! thread that runs it, so that a task stays where its data and its events are. A task that a worker spawns or wakes, or whose event it saw,
//! goes to its lane, and in the usual case no two threads meet at a lock. The shared queue takes what does not fit, and what comes from
//! threads that are no workers. A worker looks into its own lane, then into the shared queue, then into the other lanes, and takes half of
//! what it finds, as in async-executor; every [`SHARED_EVERY`] tasks it takes from the shared queue too, so that nothing waits there for ever.
//!
//! # Waking
//!
//! The protocol is the pool's (`blocking/pool.rs` there), and so tokio's. Who adds a task wakes a worker only if one sleeps and none
//! searches: one that searches finds the task. A worker that finds something and was the last to search wakes the next if there is more.
//! Both sides change their part, fence, and then look at the other's: either the one who adds sees that nobody searches any more, or the
//! worker that is about to sleep sees the task.
//!
//! No task is dropped under a lock: that runs code of the user.

use std::collections::VecDeque;
use std::task::Waker;

use gatotkaca_snap_core::task::Runnable;

use crate::primitives::{AtomicBool, AtomicUsize, Mutex, Ordering::SeqCst, fence};
use crate::sync::lock;

/// Tasks that a worker's own queue holds at most.
const OWN: usize = 512;
/// How often a worker takes from the shared queue although its own has tasks.
pub const SHARED_EVERY: usize = 64;
/// How many tasks a worker runs ahead of its queue because the one before woke them, as in tokio.
const MAX_IN_ROW: usize = 3;

/// One worker that searches, in `Queues::state`.
const SEARCHES: usize = 1;
/// One worker that is awake.
const AWAKE: usize = 1 << 16;

/// The lanes of a worker each, and the shared queue, of one runtime.
pub struct Queues {
    shared: Queue,
    own: Box<[Own]>,
    /// How many workers search, and how many are awake, those included ([`SEARCHES`], [`AWAKE`]).
    state: AtomicUsize,
    /// The workers that sleep and that nobody has woken yet. Changed together with `state`.
    sleepers: Mutex<Vec<(usize, Waker)>>,
    /// Shutting down by force: nothing is run any more.
    closed: AtomicBool,
}

/// A queue, and its length for those who only want to know whether it is worth the lock.
#[derive(Default)]
struct Queue {
    tasks: Mutex<VecDeque<Runnable>>,
    len: AtomicUsize,
}

/// What belongs to one worker. Each on cache lines of its own.
#[derive(Default)]
#[repr(align(128))]
struct Own {
    queue: Queue,
    next: Mutex<Next>,
}

#[derive(Default)]
struct Next {
    /// Woken by the task that is being polled: runs after it, ahead of the queue. Nobody else takes it.
    task: Option<Runnable>,
    /// How many tasks have run ahead of the queue since the last one from there.
    in_row: usize,
}

/// What a worker keeps between two searches.
pub struct Search {
    index: usize,
    /// Counted as one that searches.
    searches: bool,
    /// Tasks from another queue were added to this worker's lane.
    moved: bool,
    found: usize,
    random: u32,
    /// On the way from another queue to this worker's.
    taken: VecDeque<Runnable>,
}

impl Search {
    /// A search of worker `index`, which is awake.
    pub fn new(index: usize) -> Self {
        Self { index, searches: false, moved: false, found: 0, random: 0x9E37_79B9 ^ (index as u32 + 1), taken: VecDeque::new() }
    }

    pub(crate) fn index(&self) -> usize {
        self.index
    }

    /// Below `limit`. Xorshift: it only spreads the workers over the queues.
    fn random(&mut self, limit: usize) -> usize {
        self.random ^= self.random << 13;
        self.random ^= self.random >> 17;
        self.random ^= self.random << 5;
        self.random as usize % limit
    }
}

impl Queue {
    fn is_empty(&self) -> bool {
        self.len.load(SeqCst) == 0
    }

    /// Changes the queue, and the length with it.
    fn with<R>(&self, change: impl FnOnce(&mut VecDeque<Runnable>) -> R) -> R {
        let mut tasks = lock(&self.tasks);
        let result = change(&mut tasks);
        self.len.store(tasks.len(), SeqCst);
        result
    }

    fn pop(&self) -> Option<Runnable> {
        if self.is_empty() { None } else { self.with(VecDeque::pop_front) }
    }

    /// Moves half of the tasks, rounded up and at most `room`, to `to`.
    fn take_half(&self, room: usize, to: &mut VecDeque<Runnable>) {
        if !self.is_empty() {
            self.with(|tasks| to.extend(tasks.drain(..tasks.len().div_ceil(2).min(room))));
        }
    }
}

impl Queues {
    /// Empty queues for `workers` workers, each awake.
    pub fn new(workers: usize) -> Self {
        Self {
            shared: Queue::default(),
            own: (0..workers).map(|_| Own::default()).collect(),
            // Each is awake when it starts.
            state: AtomicUsize::new(workers * AWAKE),
            sleepers: Mutex::default(),
            closed: AtomicBool::new(false),
        }
    }

    pub(crate) fn is_closed(&self) -> bool {
        self.closed.load(SeqCst)
    }

    pub(crate) fn shared_is_empty(&self) -> bool {
        self.shared.is_empty()
    }

    // ===== adding =====

    /// For a task that no worker of this runtime schedules. Cancelled, and `false`, once the queues are closed.
    pub fn push_shared(&self, task: Runnable) -> bool {
        let refused = self.shared.with(|tasks| {
            // Under the lock, as `close` empties the queue under it.
            if self.is_closed() {
                return Some(task);
            }
            tasks.push_back(task);
            None
        });
        refused.is_none()
    }

    /// To the end of the lane of worker `index`, which is the calling thread. Whether the lane was empty.
    pub fn push_own(&self, index: usize, task: Runnable) -> bool {
        let (left, was_empty) = self.own[index].queue.with(|tasks| {
            let was_empty = tasks.is_empty();
            if tasks.len() < OWN && !self.is_closed() {
                tasks.push_back(task);
                (None, was_empty)
            } else {
                (Some(task), was_empty)
            }
        });
        if let Some(task) = left {
            self.push_shared(task);
        }
        was_empty
    }

    /// For a task that is woken by the one that worker `index`, the calling thread, polls: it is the next one. `true` if there is now
    /// something for another worker.
    pub(crate) fn push_next(&self, index: usize, task: Runnable) -> bool {
        let mut next = lock(&self.own[index].next);
        let left = if self.is_closed() || next.in_row >= MAX_IN_ROW { Some(task) } else { next.task.replace(task) };
        drop(next);
        let Some(task) = left else { return false };
        self.push_own(index, task);
        true
    }

    /// How many tasks another worker could take from the lane of worker `index`.
    pub fn own_len(&self, index: usize) -> usize {
        self.own[index].queue.len.load(SeqCst)
    }

    fn has_work(&self) -> bool {
        !self.shared.is_empty() || self.own.iter().any(|own| !own.queue.is_empty())
    }

    // ===== taking =====

    /// The task to run right after a poll, if that poll woke one. Without `may_run` it goes to the end of the queue.
    pub(crate) fn take_next(&self, index: usize, may_run: bool) -> Option<Runnable> {
        let mut next = lock(&self.own[index].next);
        let task = next.task.take();
        if may_run && task.is_some() {
            next.in_row += 1;
            return task;
        }
        next.in_row = 0;
        drop(next);
        if let Some(task) = task {
            self.push_own(index, task);
        }
        None
    }

    /// As [`take_next`](Self::take_next), for a worker that stops.
    pub(crate) fn give_up_next(&self, index: usize) -> Option<Runnable> {
        std::mem::take(&mut *lock(&self.own[index].next)).task
    }

    /// Everything in the shared queue.
    pub(crate) fn take_shared(&self) -> VecDeque<Runnable> {
        self.shared.with(std::mem::take)
    }

    pub(crate) fn pop_shared(&self) -> Option<Runnable> {
        self.shared.pop()
    }

    /// A task from any queue, for a thread that has none of its own.
    pub(crate) fn pop_any(&self) -> Option<Runnable> {
        self.shared.pop().or_else(|| self.own.iter().find_map(|own| own.queue.pop()))
    }

    /// A task for the worker of `search`.
    pub fn find(&self, search: &mut Search) -> Option<Runnable> {
        let task = self.look(search)?;
        self.stop_searching(search);
        search.found = search.found.wrapping_add(1);
        if search.found.is_multiple_of(SHARED_EVERY) {
            let room = OWN.saturating_sub(self.own_len(search.index));
            self.shared.take_half(room, &mut search.taken);
            self.keep_taken(search);
        }
        // After every move, also the one just above, and before the task is polled: that may take long.
        if std::mem::take(&mut search.moved) {
            // Nobody saw these while they were on their way.
            self.notify();
        }
        Some(task)
    }

    fn look(&self, search: &mut Search) -> Option<Runnable> {
        if let Some(task) = self.own[search.index].queue.pop() {
            return Some(task);
        }
        if let Some(task) = self.shared.pop() {
            self.shared.take_half(OWN, &mut search.taken);
            self.keep_taken(search);
            return Some(task);
        }
        if !self.start_searching(search) {
            return None;
        }
        let workers = self.own.len();
        let start = search.random(workers);
        for other in (start..workers).chain(0..start).filter(|other| *other != search.index) {
            self.own[other].queue.take_half(OWN, &mut search.taken);
            if !search.taken.is_empty() {
                break;
            }
        }
        let task = search.taken.pop_front();
        self.keep_taken(search);
        task
    }

    fn keep_taken(&self, search: &mut Search) {
        if search.taken.is_empty() {
            return;
        }
        self.own[search.index].queue.with(|tasks| {
            // Else they are dropped below, without the lock.
            if !self.is_closed() {
                tasks.append(&mut search.taken);
                search.moved = true;
            }
        });
        search.taken.clear();
    }

    // ===== searching and sleeping =====

    /// At most half of the workers that are awake search: more would only get in each other's way.
    fn start_searching(&self, search: &mut Search) -> bool {
        if !search.searches {
            let state = self.state.load(SeqCst);
            if 2 * (state % AWAKE) >= state / AWAKE {
                return false;
            }
            self.state.fetch_add(SEARCHES, SeqCst);
            search.searches = true;
        }
        true
    }

    fn stop_searching(&self, search: &mut Search) {
        if std::mem::take(&mut search.searches) {
            let before = self.state.fetch_sub(SEARCHES, SeqCst);
            // Whoever added a task meanwhile relied on this worker.
            if before % AWAKE == 1 {
                self.wake_for_more();
            }
        }
    }

    fn wake_for_more(&self) {
        fence(SeqCst);
        if self.has_work() {
            self.notify();
        }
    }

    /// After a task was added: wakes a worker if one sleeps and none searches.
    pub(crate) fn notify(&self) {
        fence(SeqCst);
        if !self.lacks_searcher() {
            return;
        }
        let waker = {
            let mut sleepers = lock(&self.sleepers);
            // Another thread may have been faster.
            if !self.lacks_searcher() {
                return;
            }
            let sleeper = sleepers.pop();
            if sleeper.is_some() {
                self.state.fetch_add(AWAKE + SEARCHES, SeqCst);
            }
            sleeper
        };
        if let Some((_, waker)) = waker {
            waker.wake();
        }
    }

    fn lacks_searcher(&self) -> bool {
        let state = self.state.load(SeqCst);
        state.is_multiple_of(AWAKE) && state / AWAKE < self.own.len()
    }

    /// The worker found nothing: from here on `waker` is woken for new tasks. [`stays_asleep`](Self::stays_asleep) has to follow.
    pub fn sleep(&self, search: &mut Search, waker: &Waker) {
        let searched = std::mem::take(&mut search.searches);
        let before = {
            let mut sleepers = lock(&self.sleepers);
            sleepers.push((search.index, waker.clone()));
            self.state.fetch_sub(AWAKE + if searched { SEARCHES } else { 0 }, SeqCst)
        };
        // Nobody searches now: a task may have come that was left to this worker. It may well be this one that is woken.
        if before % AWAKE == usize::from(searched) {
            self.wake_for_more();
        }
    }

    /// After a wake-up. `true` if it was for nothing: nobody has called this worker, and its lane is empty.
    pub(crate) fn stays_asleep(&self, search: &mut Search) -> bool {
        let mut sleepers = lock(&self.sleepers);
        let Some(place) = sleepers.iter().position(|(index, _)| *index == search.index) else {
            // Counted by the one who called it.
            search.searches = !self.is_closed();
            return false;
        };
        if self.own_len(search.index) == 0 && !self.is_closed() {
            return true;
        }
        // It saw events of its own.
        sleepers.swap_remove(place);
        self.state.fetch_add(AWAKE, SeqCst);
        false
    }

    /// Wakes worker `index`, which is the calling thread: it saw an event for a task while it was about to sleep.
    pub(crate) fn wake_own(&self, index: usize) {
        let waker = lock(&self.sleepers).iter().find(|(sleeper, _)| *sleeper == index).map(|(_, waker)| waker.clone());
        if let Some(waker) = waker {
            waker.wake();
        }
    }

    /// How many workers sleep.
    pub(crate) fn sleeping(&self) -> usize {
        lock(&self.sleepers).len()
    }

    /// How many workers search, and how many are awake.
    pub fn counts(&self) -> (usize, usize) {
        let state = self.state.load(SeqCst);
        (state % AWAKE, state / AWAKE)
    }

    // ===== ending =====

    /// Refuses tasks from now on, wakes every worker so that it leaves, and gives back what is queued.
    pub(crate) fn close(&self) -> Vec<Runnable> {
        self.closed.store(true, SeqCst);
        let mut left: Vec<Runnable> = Vec::new();
        self.shared.with(|tasks| left.extend(tasks.drain(..)));
        for own in &self.own {
            left.extend(lock(&own.next).task.take());
            own.queue.with(|tasks| left.extend(tasks.drain(..)));
        }
        let waiting = std::mem::take(&mut *lock(&self.sleepers));
        waiting.into_iter().for_each(|(_, waker)| waker.wake());
        left
    }
}
