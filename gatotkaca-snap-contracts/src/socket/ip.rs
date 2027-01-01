//! Options of the sockets of IPv4 (`_v4`) and IPv6 (`_v6`), TCP and UDP alike.

use super::options::options;

options! {
    /// Options of the sockets of IPv4 and IPv6.
    IpOption in Ip {
        /// How many routers may pass on what is sent: 1 to 255.
        ttl_v4(hops: u32) => IP_TTL, TtlV4(u32 = hops);
        /// How many routers may pass on what is sent: up to 255.
        unicast_hops_v6(hops: u32) => IPV6_UNICAST_HOPS, UnicastHopsV6(u32 = hops);
        /// Drop what comes with fewer hops left than this. Only for TCP, and only Linux.
        min_ttl_v4(hops: u32) => IP_MINTTL, MinTtlV4(u32 = hops);
        /// Drop what comes with fewer hops left than this. Only for TCP, and only Linux.
        min_hopcount_v6(hops: u32) => IPV6_MINHOPCOUNT, MinHopcountV6(u32 = hops);
        /// The type of service of what is sent: a byte, whose upper six bits are the DSCP. On Linux it changes the [`priority`](Self::priority) too.
        tos_v4(tos: u32) => IP_TOS, TosV4(u32 = tos);
        /// The traffic class of what is sent, as [`tos_v4`](Self::tos_v4).
        tclass_v6(class: u32) => IPV6_TCLASS, TclassV6(u32 = class);
        /// Take only IPv6, so that another socket can have the same port for IPv4. If not, IPv4 comes here too, with mapped addresses.
        only_v6(on: bool) => IPV6_V6ONLY, OnlyV6(bool = on);
        /// Bind to an address that this machine does not have, or not yet. Only Linux.
        freebind_v4(on: bool) => IP_FREEBIND, FreebindV4(bool = on);
        /// Bind to an address that this machine does not have, or not yet. Only Linux.
        freebind_v6(on: bool) => IPV6_FREEBIND, FreebindV6(bool = on);
        /// Take connections and messages for any address, for a transparent proxy. Needs `CAP_NET_ADMIN` or `CAP_NET_RAW`. Only Linux.
        ip_transparent_v4(on: bool) => IP_TRANSPARENT, TransparentV4(bool = on);
        /// Take connections and messages for any address, for a transparent proxy. Needs `CAP_NET_ADMIN` or `CAP_NET_RAW`. Only Linux.
        ip_transparent_v6(on: bool) => IPV6_TRANSPARENT, TransparentV6(bool = on);
        /// Tell the type of service of each message, in its control data (`recvmsg(2)`).
        recv_tos_v4(on: bool) => IP_RECVTOS, RecvTosV4(bool = on);
        /// Tell the traffic class of each message, in its control data (`recvmsg(2)`).
        recv_tclass_v6(on: bool) => IPV6_RECVTCLASS, RecvTclassV6(bool = on);
        /// Tell the hops left of each message, in its control data (`recvmsg(2)`). Not on Windows.
        recv_hoplimit_v6(on: bool) => IPV6_RECVHOPLIMIT, RecvHoplimitV6(bool = on);
    }
}
