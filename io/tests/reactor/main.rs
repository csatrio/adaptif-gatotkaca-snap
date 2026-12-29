//! One binary, as in `gatotkaca-web`: cargo links and runs each file of `tests/` by itself, one after another.

mod driver;
mod net;
#[cfg(target_os = "linux")]
mod options;
mod readiness;
