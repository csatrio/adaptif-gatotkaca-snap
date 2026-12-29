//! One binary, as in `gatotkaca-web`: cargo links and runs each file of `tests/` by itself, one after another.

#[cfg(target_os = "linux")]
mod as_std;
mod interface;
mod snap;
mod sockets;
