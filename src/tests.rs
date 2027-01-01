//! The tests of the library, in `tests/runtime/`: modules of the crate's own test target, so that they compile with `cfg(test)` and see
//! what is not public.

#![allow(clippy::expect_used, reason = "in a test, a missing value is the failure")]

#[cfg(target_os = "linux")]
#[path = "../tests/runtime/as_std.rs"]
mod as_std;
#[path = "../tests/runtime/cancellation.rs"]
mod cancellation;
#[path = "../tests/runtime/executor.rs"]
mod executor;
#[path = "../tests/runtime/interface.rs"]
mod interface;
#[path = "../tests/runtime/queues.rs"]
mod queues;
#[path = "../tests/runtime/snap.rs"]
mod snap;
#[path = "../tests/runtime/sockets.rs"]
mod sockets;
