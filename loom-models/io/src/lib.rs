//! The reactor of `gatotkaca-snap-core` under loom: `reactor.rs`, `source.rs`, `driver.rs`, `readiness.rs` and `slab.rs` of its `src/`, as they
//! are shipped, beside a module `sync` that has loom's types where the crate's own has std's.
//!
//! What is below them is the models' own, since loom cannot look into a wait of the system: a poller ([`poller`]) that keeps to what
//! `gatotkaca-snap-core/src/poller.rs` says of mio, and a thread without timers and a reactor without signals (`timer`, `signals`). Time does
//! not pass here (`sync::Instant`), so nothing that rests on a sleep is modelled: `Reactor::run`, and a turn that is given up for hogging.

#![allow(dead_code, unused_imports, private_interfaces, reason = "the models use a part of the crate")]

#[path = "../../../gatotkaca-snap-core/src/driver.rs"]
mod driver;
mod poller;
#[path = "../../../gatotkaca-snap-core/src/reactor.rs"]
mod reactor;
#[path = "../../../gatotkaca-snap-core/src/readiness.rs"]
mod readiness;
mod signals;
#[path = "../../../gatotkaca-snap-core/src/slab.rs"]
mod slab;
#[path = "../../../gatotkaca-snap-core/src/source.rs"]
mod source;
mod sync;
mod sys;
pub mod timer;

#[cfg(test)]
mod models;

pub use driver::Parker;
pub use poller::Os;
pub use reactor::{Reactor, Stopped};
pub use readiness::{Readiness, Registration};
pub use source::Ready;
pub use sync::Instant;

use sync::{Mutex, MutexGuard, PoisonError};

/// The system under `reactor`, for a model of another crate that lets an object become readable.
pub fn os_of(reactor: &Reactor) -> std::sync::Arc<Os> {
    reactor.poller.os()
}

/// As in `gatotkaca-snap-core/src/lib.rs`.
fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}
