//! The bitmap's read-modify-writes.

use snap_pool_loom::{
    bitmap::Bitmap,
    sync::{Arc, thread},
};

use crate::model;

/// Two wakers take the lowest sleeping bit at once: each gets a different one.
#[test]
fn take_lowest_races_take_lowest() {
    model(|| {
        let sleeping = Arc::new(Bitmap::new(3));
        sleeping.set(0);
        sleeping.set(2);
        let takers: Vec<_> = (0..2)
            .map(|_| {
                let sleeping = sleeping.clone();
                thread::spawn(move || sleeping.take_lowest())
            })
            .collect();
        let mut got: Vec<_> = takers.into_iter().map(|t| t.join().unwrap()).collect();
        got.sort_unstable();
        assert_eq!(got, [Some(0), Some(2)]);
    });
}

/// Two spawners claim a free slot at once: each gets a different one.
#[test]
fn claim_clear_races_claim_clear() {
    model(|| {
        let used = Arc::new(Bitmap::new(2));
        let claimers: Vec<_> = (0..2)
            .map(|_| {
                let used = used.clone();
                thread::spawn(move || used.claim_clear())
            })
            .collect();
        let mut got: Vec<_> = claimers.into_iter().map(|t| t.join().unwrap()).collect();
        got.sort_unstable();
        assert_eq!(got, [Some(0), Some(1)]);
        assert_eq!(used.claim_clear(), None);
    });
}
