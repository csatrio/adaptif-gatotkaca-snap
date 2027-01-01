//! Options of UDP: messages to many, and many messages in one.

use std::net::{Ipv4Addr, Ipv6Addr};

use super::options::options;

/// An interface, for the groups of IPv4.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Interface {
    /// The one the system picks by its routes.
    Any,
    /// The one that has this address.
    Address(Ipv4Addr),
    /// The one with this number (`if_nametoindex(3)`).
    Index(u32),
}

options! {
    /// Options of UDP.
    UdpOption in Udp {
        /// Allow messages to the broadcast address.
        broadcast(on: bool) => SO_BROADCAST, Broadcast(bool = on);
        /// Cut each message that is longer than this into messages of this many bytes, below the program, where it is cheap. Zero: do not. One
        /// send can still have no more than 65507 bytes with IPv4. Only Linux.
        udp_segment(bytes: u16) => UDP_SEGMENT, Segment(u16 = bytes);
        /// Receive what is sent to the group.
        join_multicast_v4(multicast: Ipv4Addr, interface: Interface) => IP_ADD_MEMBERSHIP, JoinV4(Ipv4Addr = multicast, Interface = interface);
        /// Do so no longer.
        leave_multicast_v4(multicast: Ipv4Addr, interface: Interface) => IP_DROP_MEMBERSHIP, LeaveV4(Ipv4Addr = multicast, Interface = interface);
        /// Receive what `source` sends to the group, on the interface with the address `interface`.
        join_ssm_v4(multicast: Ipv4Addr, source: Ipv4Addr, interface: Ipv4Addr) => IP_ADD_SOURCE_MEMBERSHIP,
            JoinSourceV4(Ipv4Addr = multicast, Ipv4Addr = source, Ipv4Addr = interface);
        /// Do so no longer.
        leave_ssm_v4(multicast: Ipv4Addr, source: Ipv4Addr, interface: Ipv4Addr) => IP_DROP_SOURCE_MEMBERSHIP,
            LeaveSourceV4(Ipv4Addr = multicast, Ipv4Addr = source, Ipv4Addr = interface);
        /// Receive what is sent to the group, on the interface with this number. Zero: the one the system picks.
        join_multicast_v6(multicast: Ipv6Addr, interface: u32) => IPV6_ADD_MEMBERSHIP, JoinV6(Ipv6Addr = multicast, u32 = interface);
        /// Do so no longer.
        leave_multicast_v6(multicast: Ipv6Addr, interface: u32) => IPV6_DROP_MEMBERSHIP, LeaveV6(Ipv6Addr = multicast, u32 = interface);
        /// Where messages to a group go out.
        multicast_if_v4(interface: Interface) => IP_MULTICAST_IF, InterfaceV4(Interface = interface);
        /// Where messages to a group go out: the interface with this number. Zero: the one the system picks.
        multicast_if_v6(interface: u32) => IPV6_MULTICAST_IF, InterfaceV6(u32 = interface);
        /// How many routers may pass on messages to a group: up to 255. It begins with 1, the local network.
        multicast_ttl_v4(hops: u32) => IP_MULTICAST_TTL, TtlV4(u32 = hops);
        /// How many routers may pass on messages to a group: up to 255. It begins with 1, the local network.
        multicast_hops_v6(hops: u32) => IPV6_MULTICAST_HOPS, HopsV6(u32 = hops);
        /// Whether this machine receives its own messages to a group. On, to begin with.
        multicast_loop_v4(on: bool) => IP_MULTICAST_LOOP, LoopV4(bool = on);
        /// Whether this machine receives its own messages to a group. On, to begin with.
        multicast_loop_v6(on: bool) => IPV6_MULTICAST_LOOP, LoopV6(bool = on);
        /// Whether messages to groups come that only another socket of this machine has joined. On, to begin with. Only Linux.
        multicast_all_v4(on: bool) => IP_MULTICAST_ALL, AllV4(bool = on);
        /// Whether messages to groups come that only another socket of this machine has joined. On, to begin with. Only Linux.
        multicast_all_v6(on: bool) => IPV6_MULTICAST_ALL, AllV6(bool = on);
    }
}
