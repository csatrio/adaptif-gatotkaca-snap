//! Options of every socket.

use std::ffi::{OsStr, OsString};
use std::time::Duration;

use super::options::options;

/// What closing a connection does with bytes that the peer did not acknowledge yet: see [`SocketOptions::linger`](super::SocketOptions::linger).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Linger {
    /// Closing returns at once, and the system goes on sending. This is how a socket begins.
    Off,
    /// Closing waits until they are acknowledged, or for this long, in seconds, rounded up. That can block the thread. With zero it does not
    /// wait: it throws them away and resets the connection.
    For(Duration),
}

options! {
    /// Options of every socket.
    GeneralOption in General {
        /// Bind to an address although connections from it are still winding down. On unix the standard library, and so snap, sets it for a
        /// `TcpListener`. On Windows it lets a socket take an address that another one has.
        reuse_address(on: bool) => SO_REUSEADDR, ReuseAddress(bool = on);
        /// Let several sockets bind to the same address, if each has this. Linux spreads connections or messages over them, so each thread can
        /// have a socket of its own. Not on Windows.
        reuse_port(on: bool) => SO_REUSEPORT, ReusePort(bool = on);
        /// The size of the buffer for what comes, in bytes. Linux takes twice as much for its own needs, and no more than `net.core.rmem_max`
        /// allows. For TCP it ends the automatic size, which is mostly better.
        recv_buffer_size(bytes: u32) => SO_RCVBUF, RecvBufferSize(u32 = bytes);
        /// The size of the buffer for what is sent, like [`recv_buffer_size`](Self::recv_buffer_size), with `net.core.wmem_max`.
        send_buffer_size(bytes: u32) => SO_SNDBUF, SendBufferSize(u32 = bytes);
        /// How long a receive or an accept waits. `Duration::MAX` is no limit, and zero is refused, as in the standard library. The system does
        /// not look at it for a socket that does not block: snap's own do, if they get it when they are made or by `set_read_timeout`.
        recv_timeout(time: Duration) => SO_RCVTIMEO, RecvTimeout(Duration = time);
        /// How long a send waits, like [`recv_timeout`](Self::recv_timeout), and a connect if it is set before.
        send_timeout(time: Duration) => SO_SNDTIMEO, SendTimeout(Duration = time);
        /// What closing does with bytes that are still to be sent.
        linger(linger: Linger) => SO_LINGER, Linger(Linger = linger);
        /// Put urgent bytes of TCP among the others.
        out_of_band_inline(on: bool) => SO_OOBINLINE, OutOfBandInline(bool = on);
        /// The priority of what is sent, for the queues of the interface. More than 6 needs `CAP_NET_ADMIN`. [`tos_v4`](Self::tos_v4) changes it
        /// too: set that one first. Only Linux.
        priority(priority: u32) => SO_PRIORITY, Priority(u32 = priority);
        /// The mark of what is sent, for routing and filters. Needs `CAP_NET_ADMIN` or `CAP_NET_RAW`. Only Linux.
        mark(mark: u32) => SO_MARK, Mark(u32 = mark);
        /// Use only the interface of this name, such as `eth0`. An empty name takes that back, which needs `CAP_NET_RAW`. Only Linux.
        bind_device(interface: impl AsRef<OsStr>) => SO_BINDTODEVICE, BindDevice(OsString = interface.as_ref().to_owned());
        /// The core whose connections and messages this socket gets, among those that share an address by [`reuse_port`](Self::reuse_port). Only Linux.
        cpu_affinity(cpu: u32) => SO_INCOMING_CPU, CpuAffinity(u32 = cpu);
        /// How long a call that waits asks the device before it sleeps, in microseconds. More than it was needs `CAP_NET_ADMIN`. Only Linux.
        busy_poll(time: Duration) => SO_BUSY_POLL, BusyPoll(Duration = time);
    }
}
