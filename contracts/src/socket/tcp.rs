//! Options of TCP.

use std::time::Duration;

use super::options::options;

options! {
    /// Options of TCP.
    TcpOption in Tcp {
        /// Send small pieces at once, and do not collect them while others are not acknowledged.
        tcp_nodelay(on: bool) => TCP_NODELAY, Nodelay(bool = on);
        /// Send only full segments, until this is off again or 200 ms went by. Only Linux.
        tcp_cork(on: bool) => TCP_CORK, Cork(bool = on);
        /// Acknowledge at once. The system turns it off again by itself. Only Linux.
        tcp_quickack(on: bool) => TCP_QUICKACK, Quickack(bool = on);
        /// Ask a silent peer whether it is still there, and end the connection if it is not. When, is said by the three options below; the
        /// system begins after two hours.
        keepalive(on: bool) => SO_KEEPALIVE, Keepalive(bool = on);
        /// After how much silence [`keepalive`](Self::keepalive) begins to ask, in seconds. macOS calls it `TCP_KEEPALIVE`.
        tcp_keepalive_time(time: Duration) => TCP_KEEPIDLE, KeepaliveTime(Duration = time);
        /// How long it waits between two questions, in seconds.
        tcp_keepalive_interval(time: Duration) => TCP_KEEPINTVL, KeepaliveInterval(Duration = time);
        /// After how many questions without an answer the connection ends.
        tcp_keepalive_retries(count: u32) => TCP_KEEPCNT, KeepaliveRetries(u32 = count);
        /// How long sent bytes may stay without an acknowledgement before the connection ends, in milliseconds. Zero: as long as the system
        /// tries. Only Linux.
        tcp_user_timeout(time: Duration) => TCP_USER_TIMEOUT, UserTimeout(Duration = time);
        /// How the speed is controlled, by name, such as `cubic` or `bbr`. The kernel must have it. Only Linux.
        tcp_congestion(algorithm: &str) => TCP_CONGESTION, Congestion(String = algorithm.to_owned());
        /// The largest segment, in bytes. Not on Windows.
        tcp_mss(bytes: u32) => TCP_MAXSEG, Mss(u32 = bytes);
        /// Say that there is room to send only while fewer bytes than this wait unsent. Less waits in the kernel, and what is sent is newer. Only Linux.
        tcp_notsent_lowat(bytes: u32) => TCP_NOTSENT_LOWAT, NotsentLowat(u32 = bytes);
        /// Do not wait longer each time a segment of a connection with little traffic is lost again. Only Linux.
        tcp_thin_linear_timeouts(on: bool) => TCP_THIN_LINEAR_TIMEOUTS, ThinLinearTimeouts(bool = on);
        /// For a listener: accept a connection only once data came on it, or after about this long, in seconds. Only Linux.
        tcp_defer_accept(time: Duration) => TCP_DEFER_ACCEPT, DeferAccept(Duration = time);
    }
}
