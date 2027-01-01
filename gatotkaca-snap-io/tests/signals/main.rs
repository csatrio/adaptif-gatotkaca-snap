//! Signals reach their listeners. A binary of its own with one test on each system, since a signal is for the whole process: `unix` has the
//! signals of unix, `windows` Ctrl-C. Only the module of the system is compiled, so no system builds and starts an empty run for the other.
#![allow(clippy::expect_used, reason = "in a test, a missing value is the failure")]

#[cfg(unix)]
mod unix;
#[cfg(windows)]
mod windows;
