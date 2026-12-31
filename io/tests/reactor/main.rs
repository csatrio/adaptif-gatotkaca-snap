//! One binary, as in `gatotkaca-web`: cargo links and runs each file of `tests/` by itself, one after another.

mod driver;
mod errors;
mod net;
#[cfg(target_os = "linux")]
mod options;
mod readiness;
mod timers;
mod timers_global;
mod timers_local;
