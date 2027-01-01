//! The models: each races one pair of operations of the reactor, in two threads, and says what every order of them must leave behind. A
//! lost wake-up shows as a deadlock, which loom reports.
//!
//! Left out: `Reactor::run` and the hogging of a turn, which rest on time; signals and timers, which are not here; and what is in one
//! lock from beginning to end on both sides, where the order alone is tried.

mod rig;

mod parker;
mod readiness;
mod source;
