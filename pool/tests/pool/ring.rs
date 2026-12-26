//! The ring through its safe ends: the owner's pop and the batch steal.

use std::{
    sync::{
        Arc, Barrier,
        atomic::{AtomicBool, AtomicUsize, Ordering::SeqCst},
    },
    thread,
};

use adaptif_gatotkaca_snap_pool::{MAX_RING, MIN_RING, Owner, Pop, Stealer, ring};

/// A steal that waits out a thief in flight or a growth.
fn steal_half<J>(from: &Stealer<J>, into: &Owner<J>) -> Option<J> {
    loop {
        match from.steal_half_into(into) {
            Pop::Taken(job) => return Some(job),
            Pop::Busy => thread::yield_now(),
            Pop::Empty => return None,
        }
    }
}

fn drain<J>(owner: &Owner<J>) -> Vec<J> {
    std::iter::from_fn(|| owner.pop()).collect()
}

#[test]
fn the_ends_are_what_they_say() {
    fn send<T: Send>() {}
    fn send_sync_clone<T: Send + Sync + Clone>() {}
    send::<Owner<u32>>();
    send_sync_clone::<Stealer<u32>>();
    // `Owner` is not `Sync`: if it were, both impls would apply and the call would not compile.
    trait NotSync<A> {
        fn check() {}
    }
    impl<T: ?Sized> NotSync<()> for T {}
    impl<T: ?Sized + Sync> NotSync<u8> for T {}
    <Owner<u32> as NotSync<_>>::check();
}

#[test]
#[should_panic(expected = "a power of two")]
fn a_capacity_that_is_no_power_of_two_is_refused() {
    let _ = ring::<u32>(3);
}

#[test]
fn the_limits_of_a_first_capacity_are_accepted() {
    let _ = ring::<u32>(MIN_RING);
    let _ = ring::<u32>(MAX_RING);
}

#[test]
fn the_owner_pops_in_order_through_growth_and_wrap() {
    let (owner, stealer) = ring::<u32>(2);
    assert_eq!(owner.pop(), None);
    assert!(owner.is_empty() && stealer.is_empty());
    let (mut next_in, mut next_out) = (0, 0);
    // Several rounds, so indices wrap and the ring grows several times.
    for round in 0..50u32 {
        for _ in 0..round % 11 {
            owner.push(next_in);
            next_in += 1;
        }
        assert_eq!((owner.len(), stealer.len()), ((next_in - next_out) as usize, (next_in - next_out) as usize));
        for _ in 0..(round % 7).min(owner.len() as u32) {
            assert_eq!(owner.pop(), Some(next_out));
            next_out += 1;
        }
    }
    assert_eq!(drain(&owner), (next_out..next_in).collect::<Vec<_>>());
    assert_eq!(owner.pop(), None);
}

/// The owner and a thief take from the same end: together they see every job once, in order.
#[test]
fn pops_and_single_steals_share_the_front() {
    let (owner, stealer) = ring::<u32>(4);
    for j in 0..6 {
        owner.push(j);
    }
    assert_eq!(stealer.steal(), Pop::Taken(0));
    assert_eq!(owner.pop(), Some(1));
    assert_eq!(stealer.clone().steal(), Pop::Taken(2));
    assert_eq!(drain(&owner), [3, 4, 5]);
    assert_eq!(stealer.steal(), Pop::Empty);
}

#[test]
fn a_batch_is_half_rounded_up_oldest_first() {
    let (victim, stealer) = ring::<u32>(8);
    let (thief, _) = ring::<u32>(8);
    assert_eq!(stealer.steal_half_into(&thief), Pop::Empty);
    for j in 0..7 {
        victim.push(j);
    }
    // 7 jobs: 4 taken, the oldest returned, three queued with the thief.
    assert_eq!(stealer.steal_half_into(&thief), Pop::Taken(0));
    assert_eq!((victim.len(), thief.len()), (3, 3));
    // 3 jobs: 2 taken, behind what the thief holds.
    assert_eq!(stealer.steal_half_into(&thief), Pop::Taken(4));
    // 1 job: taken, nothing to queue.
    assert_eq!(stealer.steal_half_into(&thief), Pop::Taken(6));
    assert_eq!(stealer.steal_half_into(&thief), Pop::Empty);
    assert_eq!(drain(&thief), [1, 2, 3, 5]);
    assert_eq!(victim.pop(), None);
}

/// The thief's ring is smaller than the batch, and not empty: it grows, and keeps its own jobs in front.
#[test]
fn the_thiefs_ring_grows_for_a_batch() {
    let (victim, stealer) = ring::<u32>(2);
    let (thief, thief_stealer) = ring::<u32>(2);
    for j in 0..101 {
        victim.push(j);
    }
    thief.push(1000);
    thief.push(1001);
    assert_eq!(stealer.steal_half_into(&thief), Pop::Taken(0));
    assert_eq!((victim.len(), thief_stealer.len()), (50, 52));
    let mut expected = vec![1000, 1001];
    expected.extend(1..51);
    assert_eq!(drain(&thief), expected);
    assert_eq!(drain(&victim), (51..101).collect::<Vec<_>>());
}

/// Batches into a ring whose indices have wrapped around its slots.
#[test]
fn batches_keep_order_when_both_rings_wrap() {
    let (victim, stealer) = ring::<u32>(4);
    let (thief, _) = ring::<u32>(4);
    let (mut next_in, mut seen) = (0, Vec::new());
    for round in 0..200u32 {
        for _ in 0..1 + round % 5 {
            victim.push(next_in);
            next_in += 1;
        }
        if round % 3 == 0 {
            seen.extend(victim.pop());
        }
        seen.extend(steal_half(&stealer, &thief));
        seen.extend(drain(&thief));
    }
    seen.extend(drain(&victim));
    assert_eq!(seen, (0..next_in).collect::<Vec<_>>(), "one thief and the owner by turns: the order of the pushes");
}

#[test]
fn an_owner_does_not_steal_from_itself() {
    let (owner, stealer) = ring::<u32>(2);
    owner.push(1);
    assert_eq!(owner.stealer().steal_half_into(&owner), Pop::Empty);
    assert_eq!(stealer.steal_half_into(&owner), Pop::Empty);
    assert_eq!(owner.pop(), Some(1));
}

/// Counts its drops.
struct Counted(Arc<AtomicUsize>);

impl Drop for Counted {
    fn drop(&mut self) {
        self.0.fetch_add(1, SeqCst);
    }
}

/// Jobs that were never run are dropped once, with the last end of their ring: those left with the victim, and those a batch
/// moved to the thief. The ends go in every order.
#[test]
fn queued_jobs_are_dropped_once_with_the_last_end() {
    for order in 0..3 {
        let drops = Arc::new(AtomicUsize::new(0));
        let (victim, stealer) = ring::<Counted>(2);
        let (thief, thief_stealer) = ring::<Counted>(2);
        for _ in 0..21 {
            victim.push(Counted(drops.clone()));
        }
        // One popped, one returned by the batch: dropped here, as jobs that ran.
        drop(victim.pop());
        drop(steal_half(&stealer, &thief));
        assert_eq!((drops.load(SeqCst), victim.len(), thief.len()), (2, 10, 9));
        match order {
            0 => {
                drop(victim);
                assert_eq!(drops.load(SeqCst), 2, "a stealer keeps the ring");
                drop(stealer);
                assert_eq!(drops.load(SeqCst), 12);
                drop((thief, thief_stealer));
            }
            1 => {
                drop((stealer, thief_stealer));
                assert_eq!(drops.load(SeqCst), 2, "the owners keep their rings");
                drop(thief);
                assert_eq!(drops.load(SeqCst), 11);
                drop(victim);
            }
            _ => {
                let extra = victim.stealer();
                drop((victim, stealer, thief, thief_stealer));
                assert_eq!(drops.load(SeqCst), 11, "a stealer made later keeps the ring too");
                drop(extra);
            }
        }
        assert_eq!(drops.load(SeqCst), 21);
    }
}

/// One owner pushes and pops, thieves take half into rings of their own (2 slots at first, so every ring grows) and run what they
/// took. Each job is seen once, and each thread sees the owner's jobs in the order they were pushed.
#[test]
fn thieves_and_the_owner_take_each_job_once_in_order() {
    // Shorter under miri (an interpreter): the interleavings, not the volume, matter there.
    const JOBS: usize = if cfg!(miri) { 600 } else { 300_000 };
    const THIEVES: usize = 3;
    let (owner, stealer) = ring::<usize>(2);
    let seen: Arc<Vec<AtomicUsize>> = Arc::new((0..JOBS).map(|_| AtomicUsize::new(0)).collect());
    let done = Arc::new(AtomicUsize::new(0));
    let start = Arc::new(Barrier::new(THIEVES + 1));
    let see = |seen: &[AtomicUsize], done: &AtomicUsize, last: &mut Option<usize>, j: usize| {
        assert!(last.is_none_or(|l| l < j), "{j} after {last:?}");
        *last = Some(j);
        seen[j].fetch_add(1, SeqCst);
        done.fetch_add(1, SeqCst);
    };
    let thieves: Vec<_> = (0..THIEVES)
        .map(|_| {
            let (stealer, seen, done, start) = (stealer.clone(), seen.clone(), done.clone(), start.clone());
            thread::spawn(move || {
                let (mine, _) = ring::<usize>(2);
                let mut last = None;
                start.wait();
                while done.load(SeqCst) < JOBS {
                    match stealer.steal_half_into(&mine) {
                        Pop::Taken(j) => {
                            see(&seen, &done, &mut last, j);
                            while let Some(j) = mine.pop() {
                                see(&seen, &done, &mut last, j);
                            }
                        }
                        Pop::Busy => std::hint::spin_loop(),
                        Pop::Empty => thread::yield_now(),
                    }
                }
            })
        })
        .collect();
    start.wait();
    let mut last = None;
    for j in 0..JOBS {
        owner.push(j);
        // Bursts, so that the ring fills and grows, then pops from the same end the thieves take from.
        if j % 7 == 6
            && let Some(j) = owner.pop()
        {
            see(&seen, &done, &mut last, j);
        }
    }
    for t in thieves {
        t.join().unwrap();
    }
    assert_eq!(owner.pop(), None);
    assert!(seen.iter().all(|c| c.load(SeqCst) == 1));
}

/// Workers as a scheduler has them: each pushes to its own ring, pops from it, and steals half from the others when it is empty,
/// so two of them steal from each other at the same time and grow their rings for it. Nothing is lost or seen twice, and nobody
/// waits for ever.
#[test]
fn workers_that_steal_from_each_other_lose_nothing() {
    const JOBS: usize = if cfg!(miri) { 200 } else { 100_000 };
    const WORKERS: usize = 4;
    let rings: Vec<_> = (0..WORKERS).map(|_| ring::<usize>(2)).collect();
    let stealers: Arc<Vec<Stealer<usize>>> = Arc::new(rings.iter().map(|(_, s)| s.clone()).collect());
    let seen: Arc<Vec<AtomicUsize>> = Arc::new((0..JOBS * WORKERS).map(|_| AtomicUsize::new(0)).collect());
    let done = Arc::new(AtomicUsize::new(0));
    let start = Arc::new(Barrier::new(WORKERS));
    let workers: Vec<_> = rings
        .into_iter()
        .enumerate()
        .map(|(w, (mine, _))| {
            let (stealers, seen, done, start) = (stealers.clone(), seen.clone(), done.clone(), start.clone());
            thread::spawn(move || {
                let run = |j: usize| {
                    seen[j].fetch_add(1, SeqCst);
                    done.fetch_add(1, SeqCst);
                };
                start.wait();
                let mut next = 0;
                while done.load(SeqCst) < JOBS * WORKERS {
                    // A burst of its own jobs: uneven between the workers, so that some run dry while others are full.
                    for _ in 0..(w * 13 + 1).min(JOBS - next) {
                        mine.push(w * JOBS + next);
                        next += 1;
                    }
                    for _ in 0..3 {
                        mine.pop().map(run);
                    }
                    for (v, victim) in stealers.iter().enumerate() {
                        if v != w
                            && let Pop::Taken(j) = victim.steal_half_into(&mine)
                        {
                            run(j);
                        }
                    }
                    if next == JOBS {
                        while let Some(j) = mine.pop() {
                            run(j);
                        }
                    }
                }
            })
        })
        .collect();
    for t in workers {
        t.join().unwrap();
    }
    assert!(seen.iter().all(|c| c.load(SeqCst) == 1));
}

/// Threads stop in the middle: what was taken was dropped by its taker, what is still queued, in whichever ring, is dropped with
/// the rings. Every job once.
#[test]
fn jobs_are_dropped_once_when_threads_stop_midway() {
    const JOBS: usize = if cfg!(miri) { 300 } else { 50_000 };
    const THIEVES: usize = 3;
    let drops = Arc::new(AtomicUsize::new(0));
    let stop = Arc::new(AtomicBool::new(false));
    let (owner, stealer) = ring::<Counted>(2);
    let thieves: Vec<_> = (0..THIEVES)
        .map(|_| {
            let (stealer, stop) = (stealer.clone(), stop.clone());
            thread::spawn(move || {
                let (mine, _) = ring::<Counted>(2);
                let mut round = 0usize;
                while !stop.load(SeqCst) {
                    drop(stealer.steal_half_into(&mine));
                    // Run some of what was taken, keep the rest queued.
                    round += 1;
                    if round.is_multiple_of(2) {
                        drop(mine.pop());
                    }
                }
                mine
            })
        })
        .collect();
    for j in 0..JOBS {
        owner.push(Counted(drops.clone()));
        if j % 5 == 0 {
            drop(owner.pop());
        }
    }
    stop.store(true, SeqCst);
    let rings: Vec<Owner<Counted>> = thieves.into_iter().map(|t| t.join().unwrap()).collect();
    let queued = owner.len() + rings.iter().map(Owner::len).sum::<usize>();
    assert_eq!(drops.load(SeqCst) + queued, JOBS, "taken and dropped, or still queued");
    drop((owner, stealer, rings));
    assert_eq!(drops.load(SeqCst), JOBS);
}
