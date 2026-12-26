//! The two operations that `pool/` adds to the ring: the owner's pop and the batch steal.
//!
//! The pairs: pop against a single steal (and a pop with a push behind it), pop against a batch, a batch against a push that grows the ring (and against pushes that fill it past the room the thief made), a batch against a batch
//! (one victim; and two workers that take from each other), a batch whose thief must grow its own ring against a steal from that
//! ring. Push against a single steal, and growth against it, are in `lanes.rs`. Push against pop cannot race: both are the owner's.

use snap_pool_loom::{
    ring::{Owner, Pop, Stealer, ring},
    sync::thread,
};

use crate::model;

/// A ring of `capacity` slots that holds `jobs`.
fn ring_with(capacity: usize, jobs: std::ops::Range<usize>) -> (Owner<usize>, Stealer<usize>) {
    let (owner, stealer) = ring(capacity);
    for j in jobs {
        owner.push(j);
    }
    (owner, stealer)
}

/// Every job left, once the other threads are joined.
fn drain(owner: &Owner<usize>) -> Vec<usize> {
    std::iter::from_fn(|| owner.pop()).collect()
}

/// One attempt of a thief with a ring of its own that holds `own`: what it was given to run, then its ring's content.
fn batch(from: &Stealer<usize>, mine: &Owner<usize>) -> Vec<usize> {
    let mut got: Vec<usize> = match from.steal_half_into(mine) {
        Pop::Taken(j) => vec![j],
        Pop::Busy | Pop::Empty => Vec::new(),
    };
    got.extend(drain(mine));
    got
}

fn increasing(jobs: &[usize]) -> bool {
    jobs.windows(2).all(|w| w[0] < w[1])
}

/// `parts` together are the jobs `0..n`, each once.
fn assert_each_once(n: usize, parts: &[&[usize]]) {
    let mut all: Vec<usize> = parts.iter().flat_map(|p| p.iter().copied()).collect();
    all.sort_unstable();
    assert_eq!(all, (0..n).collect::<Vec<_>>(), "{parts:?}");
}

/// The owner pops twice while a thief steals one job. The owner never finds the ring empty while a job is left that the thief did
/// not take, whatever the thief's claim is doing; each job is taken once.
#[test]
fn pop_races_steal() {
    model(|| {
        let (owner, stealer) = ring_with(2, 0..2);
        let thief = thread::spawn(move || match stealer.steal() {
            Pop::Taken(j) => vec![j],
            Pop::Busy | Pop::Empty => Vec::new(),
        });
        let popper = thread::spawn(move || {
            let popped: Vec<usize> = (0..2).filter_map(|_| owner.pop()).collect();
            (popped, owner)
        });
        let stolen = thief.join().unwrap();
        let (popped, owner) = popper.join().unwrap();
        assert_eq!(popped.len(), 2 - stolen.len(), "popped {popped:?}, stolen {stolen:?}");
        assert!(increasing(&popped));
        assert_each_once(2, &[&popped, &stolen]);
        assert_eq!(owner.pop(), None);
    });
}

/// The owner pops and pushes into a full ring (2 slots) while a thief steals one job. The pop leaves the steal head to the thief,
/// so the push that follows does not reuse the slot the thief has claimed and not yet read: it grows the ring, after the release.
#[test]
fn pop_then_push_races_steal() {
    model(|| {
        let (owner, stealer) = ring_with(2, 0..2);
        let thief = thread::spawn(move || match stealer.steal() {
            Pop::Taken(j) => vec![j],
            Pop::Busy | Pop::Empty => Vec::new(),
        });
        let popper = thread::spawn(move || {
            let popped: Vec<usize> = owner.pop().into_iter().collect();
            owner.push(2);
            (popped, owner)
        });
        let stolen = thief.join().unwrap();
        let (popped, owner) = popper.join().unwrap();
        assert_eq!(popped.len(), 1, "two jobs and one thief: the owner finds one");
        let rest = drain(&owner);
        assert!(increasing(&rest));
        assert_each_once(3, &[&popped, &stolen, &rest]);
    });
}

/// The owner pops twice while a thief takes a batch (2 of 3 jobs, if it is first). The owner takes what the claim does not cover,
/// and the thief's release finds the real head where the pops left it.
#[test]
fn pop_races_steal_half() {
    model(|| {
        let (owner, stealer) = ring_with(4, 0..3);
        let thief = thread::spawn(move || {
            let (mine, _) = ring::<usize>(2);
            batch(&stealer, &mine)
        });
        let popper = thread::spawn(move || {
            let popped: Vec<usize> = (0..2).filter_map(|_| owner.pop()).collect();
            (popped, owner)
        });
        let stolen = thief.join().unwrap();
        let (popped, owner) = popper.join().unwrap();
        assert_eq!(popped.len(), 2.min(3 - stolen.len()), "popped {popped:?}, stolen {stolen:?}");
        assert!(increasing(&popped) && increasing(&stolen));
        // The release left the ring at rest: the owner's later operations work.
        owner.push(3);
        assert_each_once(4, &[&popped, &stolen, &drain(&owner)]);
    });
}

/// A thief takes a batch from a full ring (4 slots) while the owner's push grows it: the freeze waits for the claim, the claim does
/// not begin on a frozen ring, and the thief reads the array its claim belongs to. Then a second push into the grown ring.
#[test]
fn steal_half_races_push_with_growth() {
    model(|| {
        let (owner, stealer) = ring_with(4, 0..4);
        let thief = thread::spawn(move || {
            let (mine, _) = ring::<usize>(2);
            batch(&stealer, &mine)
        });
        let pusher = thread::spawn(move || {
            owner.push(4);
            owner.push(5);
            owner
        });
        let stolen = thief.join().unwrap();
        let owner = pusher.join().unwrap();
        let rest = drain(&owner);
        assert!(increasing(&stolen) && increasing(&rest));
        // A batch is the front of the ring: everything stolen is older than everything left.
        assert!(stolen.last().is_none_or(|s| rest.first().is_none_or(|r| s < r)), "stolen {stolen:?}, left {rest:?}");
        assert_each_once(6, &[&stolen, &rest]);
    });
}

/// A thief with a full ring (2 slots) takes from a victim that holds one job when it looks, and three when it claims: it made no
/// room, so it takes the one job that needs none, and writes over nothing in its own ring.
#[test]
fn steal_half_takes_no_more_than_fits_while_the_victim_fills() {
    model(|| {
        let (owner, stealer) = ring_with(4, 0..1);
        let thief = thread::spawn(move || {
            let (mine, _) = ring::<usize>(2);
            mine.push(3);
            mine.push(4);
            batch(&stealer, &mine)
        });
        let pusher = thread::spawn(move || {
            owner.push(1);
            owner.push(2);
            owner
        });
        let stolen = thief.join().unwrap();
        let owner = pusher.join().unwrap();
        assert_each_once(5, &[&stolen, &drain(&owner)]);
    });
}

/// Two thieves take a batch from one victim: one claim at a time, the other sees `Busy` or what the first left.
#[test]
fn steal_half_races_steal_half() {
    model(|| {
        let (owner, stealer) = ring_with(4, 0..4);
        let thieves: Vec<_> = (0..2)
            .map(|_| {
                let stealer = stealer.clone();
                thread::spawn(move || {
                    let (mine, _) = ring::<usize>(2);
                    batch(&stealer, &mine)
                })
            })
            .collect();
        let stolen: Vec<Vec<usize>> = thieves.into_iter().map(|t| t.join().unwrap()).collect();
        let rest = drain(&owner);
        assert!(increasing(&stolen[0]) && increasing(&stolen[1]) && increasing(&rest));
        assert!(stolen.iter().any(|s| !s.is_empty()), "a thief alone at the ring takes jobs");
        assert_each_once(4, &[&stolen[0], &stolen[1], &rest]);
    });
}

/// A thief whose own ring is full (2 slots) takes a batch: it grows its ring first, while another thread steals from that ring.
/// The jobs it had stay in front of the one it took, and none is lost in the move to the larger array.
#[test]
fn steal_half_into_a_ring_that_grows_races_steal() {
    model(|| {
        let (victim, stealer) = ring_with(4, 0..4);
        let (mine, my_stealer) = ring::<usize>(2);
        mine.push(10);
        mine.push(11);
        let thief = thread::spawn(move || {
            let run = stealer.steal_half_into(&mine);
            (run, drain(&mine))
        });
        let other = thread::spawn(move || my_stealer.steal());
        let (run, kept) = thief.join().unwrap();
        // Alone at the victim: the batch is taken.
        assert_eq!(run, Pop::Taken(0));
        // The thief runs its ring's jobs in order: those it had, then the one it took. The other thread takes whichever is in
        // front when it comes, or nothing (the thief was growing its ring, or had emptied it).
        let order = [10, 11, 1];
        let mut all = kept.clone();
        if let Pop::Taken(j) = other.join().unwrap() {
            all.push(j);
        }
        assert!(kept.windows(2).all(|w| order.iter().position(|j| *j == w[0]) < order.iter().position(|j| *j == w[1])), "{kept:?}");
        all.sort_unstable();
        assert_eq!(all, [1, 10, 11]);
        assert_eq!(drain(&victim), [2, 3]);
    });
}

/// Two workers with full rings (4 slots) take a batch from each other at once, and each must grow its ring for it. Room is made
/// before the claim, so neither waits for the other while it holds a claim: both return (a wait for ever is a failed model).
#[test]
fn two_workers_steal_half_from_each_other() {
    model(|| {
        let (a, steal_a) = ring_with(4, 0..4);
        let (b, steal_b) = ring_with(4, 4..8);
        let worker_a = thread::spawn(move || {
            let run = steal_b.steal_half_into(&a);
            (run, a)
        });
        let worker_b = thread::spawn(move || {
            let run = steal_a.steal_half_into(&b);
            (run, b)
        });
        let (run_a, a) = worker_a.join().unwrap();
        let (run_b, b) = worker_b.join().unwrap();
        let ran: Vec<usize> = [run_a, run_b]
            .into_iter()
            .filter_map(|run| match run {
                Pop::Taken(j) => Some(j),
                Pop::Busy | Pop::Empty => None,
            })
            .collect();
        assert_each_once(8, &[&ran, &drain(&a), &drain(&b)]);
    });
}
