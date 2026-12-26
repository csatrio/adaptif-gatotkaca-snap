//! The parker and the cell. The padding and the backoff are `crossbeam-utils`' own.

use std::time::{Duration, Instant};

use adaptif_gatotkaca_snap_pool::sync::{Parker, UnsafeCell};

#[test]
fn a_wake_before_the_park_is_kept() {
    let parker = Parker::new();
    parker.unparker().unpark();
    // Would wait for ever without the token.
    parker.park(None);
    let waker = parker.unparker();
    let thread = std::thread::spawn(move || waker.unpark());
    parker.park(None);
    thread.join().unwrap();
    // With a limit and no wake, it returns.
    let start = Instant::now();
    while start.elapsed() < Duration::from_millis(5) {
        parker.park(Some(Duration::from_millis(5)));
    }
}

#[test]
fn the_cell_gives_its_pointer() {
    let cell = UnsafeCell::new(1u32);
    // SAFETY: the cell is this test's alone.
    cell.with_mut(|p| unsafe { *p += 1 });
    // SAFETY: as above.
    assert_eq!(cell.with(|p| unsafe { *p }), 2);
}
