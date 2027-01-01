//! The models: each races one pair of operations of a task, in two threads, and says what every order of them must leave behind.
//!
//! Pairs that are left out: two polls of a join handle, and a poll of it against its drop, need `&mut` of the same handle; two runs of a
//! task need its one runnable twice.

mod rig;

mod cancel;
mod join;
mod wake;
