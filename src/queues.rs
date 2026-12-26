//! Where ready tasks wait, which workers sleep, and who holds the place of a worker.
//!
//! Each worker has a ring of its own (`adaptif-gatotkaca-snap-pool`), which it alone pushes to and pops from, and from which the
//! others steal half at once; a slot for the one task that runs next; and what it keeps between two searches. Ring and search state
//! are its [`Place`], which lives in a thread-local of the thread that is that worker: no lock, and no other thread reaches it. A
//! task that a worker spawns or wakes, or whose event it saw, goes to its place. The inject queue, one `VecDeque` behind a lock,
//! takes what comes from threads that are no workers: it keeps the order in which one thread spawns.
//!
//! A worker looks at its ring, then at the inject queue, of which it takes a share along, and then, as a searcher, at the rings of
//! the others, from a random one on. Every [`INJECT_EVERY`] tasks it takes a share of the inject queue too, so that nothing waits
//! there for ever. A ring that is full grows.
//!
//! # Waking
//!
//! The protocol is [`Sleepers`]', of the pool: who adds a task wakes a worker only if one sleeps and none searches, a searcher that
//! finds something and was the last one wakes the next if there is more, and a worker asks whether there is work once more after it
//! is counted as sleeping. The question is [`Queues::has_work`]; a ring and the inject queue are written before the fence of
//! [`Sleepers::notify_one`], so the answer sees them. [`Queues::wake`] is the one place that wakes a worker, by its index.
//!
//! # The thread-local
//!
//! [`with_place`] borrows it shared, and only for steps that run no code of the user: a push, a pop, a count. A task is never run,
//! dropped or woken inside it, and it is borrowed mutably only where a place comes or goes ([`Queues::take_place`],
//! [`Queues::return_place`], [`Queues::leave`]), which no such step calls. So a waker that runs inside a
//! poll, inside the drop of a future, or inside the reactor's round on this thread always finds the place free.
//!
//! # The place of a worker
//!
//! A place that no thread has lies in its lane's `home`. A worker thread takes it from there when it starts. In `block_in_place` it
//! puts it back, for a thread of the blocking pool to take; when its poll has returned it takes it again, at once if nobody has it,
//! else after it has said that it wants it, which the thread that has it sees before each task and when it sleeps.
//!
//! # Closing
//!
//! [`Queues::close`] sets the flag, fences and empties every queue, from the thread of the shutdown. A worker that adds a task
//! looks at the flag after it, behind the same fence: either the shutdown takes the task, or the worker sees the flag and drops
//! what it holds. No task is dropped under a lock or inside the thread-local's borrow: that runs code of the user.

use std::cell::{Cell, RefCell};
use std::collections::VecDeque;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering::SeqCst, fence};
use std::sync::{Condvar, Mutex};
use std::task::Waker;
use std::thread;

use adaptif_gatotkaca_snap_pool::{Owner, Pop, Sleepers, Stealer, ring};
use adaptif_gatotkaca_snap_task::{Runnable, Slot};

use crate::sync::{lock, wait};

/// Tasks a worker's ring holds at first, as tokio's. It grows when it is full, and keeps the size of its largest burst.
const RING: usize = 256;
/// How often a worker takes from the inject queue although its own ring has tasks.
const INJECT_EVERY: usize = 64;
/// How many tasks a worker moves from the inject queue to its ring at most, beside the one it runs.
const INJECT_SHARE: usize = 256;
/// How many tasks a worker runs ahead of its ring because the one before woke them, as in tokio.
const MAX_IN_ROW: usize = 3;

thread_local! {
    /// The place of the worker that this thread is.
    static PLACE: RefCell<Option<Place>> = const { RefCell::new(None) };
}

/// Runs `step` with the place of this thread, if it has one. `step` runs no code of the user (module docs).
fn with_place<R>(step: impl FnOnce(&Place) -> R) -> Option<R> {
    PLACE.try_with(|place| place.try_borrow().ok()?.as_ref().map(step)).ok().flatten()
}

fn set_place(place: Option<Place>) -> Option<Place> {
    PLACE.try_with(|here| here.try_borrow_mut().map(|mut here| std::mem::replace(&mut *here, place)).ok()).ok().flatten().flatten()
}

pub(crate) struct Queues {
    inject: Inject,
    lanes: Box<[Lane]>,
    sleepers: Sleepers,
    /// Shutting down by force: nothing is run any more.
    closed: AtomicBool,
}

/// The queue of every thread that is no worker, and its length for those who only want to know whether it is worth the lock.
#[derive(Default)]
struct Inject {
    tasks: Mutex<VecDeque<Runnable>>,
    len: AtomicUsize,
}

/// What the other threads see of one worker. Each on cache lines of its own.
#[repr(align(128))]
struct Lane {
    stealer: Stealer<Runnable>,
    /// Woken by the task that the worker polls: runs after it, ahead of the ring. Only a shutdown takes it away.
    next: Apart<Slot>,
    /// Of the thread that has the place: ends its sleep.
    waker: Mutex<Option<Waker>>,
    /// The place while no thread has it.
    home: Mutex<Option<Place>>,
    /// The place came home.
    returned: Condvar,
    /// The worker's own thread waits for the place.
    wanted: AtomicBool,
}

/// Written at every poll: away from what the thieves read.
#[repr(align(128))]
struct Apart<T>(T);

/// What a worker owns: its ring, and what it keeps between two searches. It moves to another thread as a whole.
pub(crate) struct Place {
    index: usize,
    ring: Owner<Runnable>,
    /// Counted as one that searches.
    searching: Cell<bool>,
    /// Counted as one that sleeps: a task it gets now has to end its wait.
    asleep: Cell<bool>,
    /// How many tasks have run ahead of the ring since the last one from there.
    in_row: Cell<usize>,
    found: Cell<usize>,
    random: Cell<u32>,
}

impl Place {
    /// Below `limit`. Xorshift: it only spreads the workers over the rings.
    fn random(&self, limit: usize) -> usize {
        let mut random = self.random.get();
        random ^= random << 13;
        random ^= random >> 17;
        random ^= random << 5;
        self.random.set(random);
        random as usize % limit
    }
}

impl Inject {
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

    /// Moves half of the tasks, rounded up and at most [`INJECT_SHARE`], to the end of `ring`, in order. Whether there were any.
    fn share_with(&self, ring: &Owner<Runnable>) -> bool {
        if self.is_empty() {
            return false;
        }
        // A push never waits for long, and runs nothing of the user: a thief gives its claim back without waiting (pool, R37).
        self.with(|tasks| {
            let share = tasks.len().div_ceil(2).min(INJECT_SHARE);
            tasks.drain(..share).for_each(|task| ring.push(task));
            share > 0
        })
    }
}

impl Queues {
    /// For `workers` workers, whose places wait in their lanes.
    pub(crate) fn new(workers: usize) -> Self {
        let lanes = (0..workers).map(|index| {
            let (ring, stealer) = ring(RING);
            let place = Place {
                index,
                ring,
                searching: Cell::new(false),
                asleep: Cell::new(false),
                in_row: Cell::new(0),
                found: Cell::new(0),
                random: Cell::new(0x9E37_79B9 ^ (index as u32 + 1)),
            };
            Lane {
                stealer,
                next: Apart(Slot::new()),
                waker: Mutex::new(None),
                home: Mutex::new(Some(place)),
                returned: Condvar::new(),
                wanted: AtomicBool::new(false),
            }
        });
        Self { inject: Inject::default(), lanes: lanes.collect(), sleepers: Sleepers::new(workers), closed: AtomicBool::new(false) }
    }

    pub(crate) fn is_closed(&self) -> bool {
        self.closed.load(SeqCst)
    }

    pub(crate) fn inject_is_empty(&self) -> bool {
        self.inject.is_empty()
    }

    // ===== adding =====

    /// For a task that no worker of this runtime schedules. Cancelled, and `false`, once the queues are closed.
    pub(crate) fn push_inject(&self, task: Runnable) -> bool {
        let refused = self.inject.with(|tasks| {
            // Under the lock, as `close` empties the queue under it.
            if self.is_closed() {
                return Some(task);
            }
            tasks.push_back(task);
            None
        });
        refused.is_none()
    }

    /// For a task that is woken by the one this thread polls: it is the next one, and what was the next one goes to the ring, where
    /// another worker may take it. After [`MAX_IN_ROW`] of them it goes to the ring itself. Gives the task back if this thread has no
    /// place.
    pub(crate) fn push_next(&self, task: Runnable) -> Option<Runnable> {
        if self.is_closed() {
            drop(task);
            return None;
        }
        let mut task = Some(task);
        let to_ring = with_place(|place| {
            let task = task.take()?;
            let waits = if place.in_row.get() >= MAX_IN_ROW { Some(task) } else { self.lanes[place.index].next.0.replace(Some(task)) };
            let to_ring = waits.is_some();
            waits.into_iter().for_each(|task| place.ring.push(task));
            Some((place.index, to_ring))
        });
        match to_ring.flatten() {
            Some((_, true)) => self.pushed_to_ring(true),
            // `close` takes it out of the slot, or this sees the flag: both read and write in one order (`SeqCst`).
            Some((index, false)) if self.is_closed() => drop(self.lanes[index].next.0.take()),
            _ => {}
        }
        task
    }

    /// To the end of the ring of this thread. For a task whose event this worker saw while it had no task: nobody else is told, it
    /// goes there next, and if it sleeps its wait is over. And `rescheduled`, for a task that woke itself during its poll: another
    /// worker is told if there is more to do than it. Gives the task back if this thread has no place.
    pub(crate) fn push_own(&self, task: Runnable, rescheduled: bool) -> Option<Runnable> {
        if self.is_closed() {
            drop(task);
            return None;
        }
        let mut task = Some(task);
        let pushed = with_place(|place| {
            let task = task.take()?;
            let more = !place.ring.is_empty();
            place.ring.push(task);
            // It saw the event while it waited: the wait is over.
            Some((rescheduled && more, place.asleep.get().then_some(place.index)))
        });
        if let Some((tell, asleep)) = pushed.flatten() {
            self.pushed_to_ring(tell);
            asleep.into_iter().for_each(|index| self.wake(index));
        }
        task
    }

    /// After a push to the ring of this thread: wakes a worker for it if `tell`, and takes the push back if the queues were closed
    /// meanwhile (module docs, "Closing").
    fn pushed_to_ring(&self, tell: bool) {
        if tell {
            self.notify();
        } else {
            fence(SeqCst);
        }
        if self.is_closed() {
            drop(self.empty_own());
        }
    }

    /// Everything that the ring and the slot of this thread hold, for the caller to drop.
    pub(crate) fn empty_own(&self) -> Vec<Runnable> {
        with_place(|place| {
            let mut left: Vec<Runnable> = self.lanes[place.index].next.0.take().into_iter().collect();
            left.extend(std::iter::from_fn(|| place.ring.pop()));
            left
        })
        .unwrap_or_default()
    }

    /// How many tasks another worker could take from the ring of this thread.
    pub(crate) fn own_len(&self) -> usize {
        with_place(|place| place.ring.len()).unwrap_or(0)
    }

    /// What a worker that sleeps, or stops searching, has to see: a task that any worker may take.
    fn has_work(&self) -> bool {
        !self.inject.is_empty() || self.lanes.iter().any(|lane| !lane.stealer.is_empty())
    }

    // ===== taking =====

    /// The task to run right after a poll, if that poll woke one. Without `may_run` it goes to the end of the ring.
    pub(crate) fn take_next(&self, may_run: bool) -> Option<Runnable> {
        with_place(|place| {
            let task = self.lanes[place.index].next.0.take();
            if may_run && task.is_some() {
                place.in_row.set(place.in_row.get() + 1);
                return task;
            }
            place.in_row.set(0);
            // This thread goes there next: nobody is told.
            task.into_iter().for_each(|task| place.ring.push(task));
            None
        })
        .flatten()
    }

    /// As [`take_next`](Self::take_next), for a worker that stops: the task is the caller's.
    pub(crate) fn give_up_next(&self) -> Option<Runnable> {
        with_place(|place| {
            place.in_row.set(0);
            self.lanes[place.index].next.0.take()
        })
        .flatten()
    }

    pub(crate) fn pop_inject(&self) -> Option<Runnable> {
        self.inject.pop()
    }

    /// A task for the worker that this thread is.
    pub(crate) fn find(&self) -> Option<Runnable> {
        with_place(|place| {
            let (task, mut moved) = self.look(place)?;
            if place.searching.replace(false) {
                // Whoever added a task meanwhile relied on this worker: the last one that searched looks for it.
                let next = self.sleepers.stop_searching(|| self.has_work());
                next.into_iter().for_each(|index| self.wake(index));
            }
            let found = place.found.get().wrapping_add(1);
            place.found.set(found);
            if found.is_multiple_of(INJECT_EVERY) {
                moved |= self.inject.share_with(&place.ring);
            }
            if moved {
                // Nobody was told of these when they came to the inject queue while a worker searched, and now they are here.
                self.notify();
            }
            Some(task)
        })
        .flatten()
    }

    /// The task, and whether others came from the inject queue to this ring with it.
    fn look(&self, place: &Place) -> Option<(Runnable, bool)> {
        if let Some(task) = place.ring.pop() {
            return Some((task, false));
        }
        if let Some(task) = self.inject.pop() {
            return Some((task, self.inject.share_with(&place.ring)));
        }
        if !place.searching.get() {
            // At most half of the workers that are awake search: more would only get in each other's way.
            if !self.sleepers.try_start_searching() {
                return None;
            }
            place.searching.set(true);
        }
        let workers = self.lanes.len();
        loop {
            let start = place.random(workers);
            let mut busy = false;
            for other in (start..workers).chain(0..start).filter(|other| *other != place.index) {
                match self.lanes[other].stealer.steal_half_into(&place.ring) {
                    // The rest of the half is in this ring: the last searcher's look at the queues tells the next worker.
                    Pop::Taken(task) => return Some((task, false)),
                    Pop::Busy => busy = true,
                    Pop::Empty => {}
                }
            }
            if !busy || self.is_closed() {
                // What came while this worker was not yet counted as a searcher.
                return self.inject.pop().map(|task| (task, self.inject.share_with(&place.ring)));
            }
            // Another thief is in the middle of taking from a ring, or its owner makes it larger: there may be tasks in a moment.
            thread::yield_now();
        }
    }

    // ===== sleeping and waking =====

    /// After a task was added: wakes a worker if one sleeps and none searches.
    pub(crate) fn notify(&self) {
        if let Some(index) = self.sleepers.notify_one() {
            self.wake(index);
        }
    }

    /// Ends the sleep of worker `index`, wherever it sleeps, or keeps its next one from waiting.
    pub(crate) fn wake(&self, index: usize) {
        // Under the lock: the place may be moving to another thread, whose waker comes then.
        if let Some(waker) = &*lock(&self.lanes[index].waker) {
            waker.wake_by_ref();
        }
    }

    /// The worker that this thread is found nothing. From here on it is counted as sleeping, and a task for it ends its wait. It
    /// waits while [`may_sleep`](Self::may_sleep), and then says [`woke_up`](Self::woke_up).
    pub(crate) fn about_to_sleep(&self) {
        with_place(|place| {
            place.asleep.set(true);
            // Nobody may search now: a task may have come that was left to this worker. It may well be this one that is woken.
            let wake = self.sleepers.sleep(place.index, place.searching.replace(false), || self.has_work());
            wake.into_iter().for_each(|index| self.wake(index));
        });
    }

    /// Whether the worker that this thread is has no reason to end its sleep: nobody has called it, its ring is empty (it has
    /// seen no event itself), its own thread does not want the place back, and the queues are open.
    pub(crate) fn may_sleep(&self) -> bool {
        with_place(|place| {
            !self.is_closed()
                && place.ring.is_empty()
                && !self.sleepers.is_notified(place.index)
                && !self.lanes[place.index].wanted.load(SeqCst)
        })
        .unwrap_or(false)
    }

    /// The sleep is over. If another thread called this worker it is counted as a searcher by that.
    pub(crate) fn woke_up(&self) {
        with_place(|place| {
            place.asleep.set(false);
            place.searching.set(self.sleepers.wake_up(place.index));
        });
    }

    /// How many workers sleep.
    #[cfg(test)]
    pub(crate) fn sleeping(&self) -> usize {
        self.sleepers.state().sleeping()
    }

    // ===== the place of a worker =====

    /// Makes this thread worker `index`, if no thread is. With `wait`, for the worker's own thread, it asks whoever has the place
    /// to give it back, and waits for that. `waker` ends the sleep of this thread.
    pub(crate) fn take_place(&self, index: usize, waker: &Waker, wait_for_it: bool) -> bool {
        let lane = &self.lanes[index];
        let mut home = lock(&lane.home);
        let place = loop {
            if let Some(place) = home.take() {
                break place;
            }
            if !wait_for_it {
                return false;
            }
            // Seen before each task, and before and after a sleep, which the wake ends.
            lane.wanted.store(true, SeqCst);
            self.wake(index);
            home = wait(&lane.returned, home);
        };
        if wait_for_it {
            lane.wanted.store(false, SeqCst);
        }
        // Before the place can sleep here, and under the lock of `home`: whoever finds it gone finds this waker.
        *lock(&lane.waker) = Some(waker.clone());
        drop(home);
        drop(set_place(Some(place)));
        true
    }

    /// Whether the own thread of worker `index` waits for the place.
    pub(crate) fn is_wanted(&self, index: usize) -> bool {
        self.lanes[index].wanted.load(SeqCst)
    }

    /// Gives the place of this thread up, for another thread to take. `false` if it has none.
    pub(crate) fn return_place(&self) -> bool {
        let Some(place) = set_place(None) else { return false };
        let lane = &self.lanes[place.index];
        *lock(&lane.home) = Some(place);
        lane.returned.notify_all();
        true
    }

    /// The worker that this thread is ends, with its place.
    pub(crate) fn leave(&self) {
        drop(set_place(None));
    }

    // ===== ending =====

    /// Refuses tasks from now on, wakes every worker so that it leaves, and gives back what is queued.
    pub(crate) fn close(&self) -> Vec<Runnable> {
        self.closed.store(true, SeqCst);
        // Pairs with the fence after a worker's push (`pushed_to_ring`).
        fence(SeqCst);
        let mut left: Vec<Runnable> = Vec::new();
        self.inject.with(|tasks| left.extend(tasks.drain(..)));
        for lane in &self.lanes {
            left.extend(lane.next.0.take());
            loop {
                match lane.stealer.steal() {
                    Pop::Taken(task) => left.push(task),
                    Pop::Empty => break,
                    Pop::Busy => thread::yield_now(),
                }
            }
        }
        (0..self.lanes.len()).for_each(|index| self.wake(index));
        left
    }
}
