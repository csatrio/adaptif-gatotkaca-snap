//! The options of a socket: TCP, UDP and Unix.
//!
//! [`SocketOptions`] is a list of them, that is set on any number of sockets. It has the names and the meaning of the one in
//! `adaptif-gatotkaca-iouring`, and so mostly those of the crate `socket2`. Here it is only data. Who sets it is snap's `io` crate: with
//! `ApplyOptions`, and in whatever binds or connects a socket.
//!
//! # When to set them
//!
//! All of them can be set on a socket that is neither bound nor connected yet. Some have to be: `reuse_address`, `reuse_port`, `only_v6`,
//! `freebind_v4`, `freebind_v6`, `ip_transparent_v4` and `ip_transparent_v6` matter while it is bound. The standard library makes and binds a
//! socket in one step, which is too late for these. `bind` and `connect` of snap's sockets take the options, and set them in time.
//!
//! What a TCP listener has goes to the connections it accepts, but for a few options.
//!
//! # On which system
//!
//! One that the system does not have, or that snap does not know there, is refused with the kind `Unsupported`. Linux has them all. The method
//! says so where not every one of Linux, macOS, FreeBSD and Windows does.

mod general;
mod ip;
mod options;
mod tcp;
mod udp;
mod unix;

pub use general::{GeneralOption, Linger};
pub use ip::IpOption;
pub use options::{Refused, SocketOption, SocketOptions};
pub use tcp::TcpOption;
pub use udp::{Interface, UdpOption};
pub use unix::UnixOption;
