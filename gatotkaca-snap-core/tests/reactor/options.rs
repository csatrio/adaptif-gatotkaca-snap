//! `SocketOptions` of the contracts against the real kernel: each option is set by `ApplyOptions` and read back. Taken over from
//! `adaptif-gatotkaca-iouring`, which has the same list.

use std::ffi::c_int;
use std::io;
use std::net::{Ipv4Addr, Ipv6Addr, SocketAddr, TcpListener, TcpStream, UdpSocket};
use std::os::fd::{AsFd, AsRawFd, FromRawFd, OwnedFd};
use std::os::linux::net::SocketAddrExt;
use std::os::unix::net::{SocketAddr as UnixSocketAddr, UnixDatagram, UnixListener};
use std::time::Duration;

use gatotkaca_snap_contracts::socket::{Interface, Linger, SocketOptions};
use gatotkaca_snap_core::{
    ApplyOptions, accept_tcp, bind_udp, bind_unix_datagram, listen_tcp, listen_unix, open_tcp, open_unix, start_unix,
};
use libc::{IPPROTO_IP as IP, IPPROTO_IPV6 as V6, IPPROTO_TCP as TCP, IPPROTO_UDP as UDP, SOL_SOCKET as ANY};

fn options() -> SocketOptions {
    SocketOptions::new()
}

/// A socket that is neither bound nor connected.
fn socket(family: c_int, kind: c_int) -> io::Result<OwnedFd> {
    // SAFETY: a plain call; the result is checked and nobody else has it.
    unsafe {
        let fd = libc::socket(family, kind | libc::SOCK_CLOEXEC, 0);
        if fd < 0 { Err(io::Error::last_os_error()) } else { Ok(OwnedFd::from_raw_fd(fd)) }
    }
}

/// The value of an option, as many bytes as the kernel has.
fn read(socket: &impl AsFd, level: c_int, number: c_int) -> io::Result<Vec<u8>> {
    let (mut bytes, mut len) = ([0u8; 64], 64);
    // SAFETY: the kernel writes at most `len` bytes, which are there.
    let got = unsafe { libc::getsockopt(socket.as_fd().as_raw_fd(), level, number, bytes.as_mut_ptr().cast(), &raw mut len) };
    if got == 0 { Ok(bytes[..len as usize].to_vec()) } else { Err(io::Error::last_os_error()) }
}

/// An option that is an `int`, or a byte, as some of IPv4 are when they fit.
fn int(socket: &impl AsFd, level: c_int, number: c_int) -> io::Result<c_int> {
    let bytes = read(socket, level, number)?;
    Ok(match bytes[..] {
        [byte] => byte.into(),
        [a, b, c, d] => c_int::from_ne_bytes([a, b, c, d]),
        _ => panic!("not an int: {bytes:?}"),
    })
}

/// What an option is called, how it is set, and where and with which value it is found then.
type Case = (&'static str, SocketOptions, c_int, c_int, c_int);

/// Set each option on a socket of its own and read it back. The value was another before, so that it is this option that did it.
fn each_is_read_back(family: c_int, kind: c_int, cases: &[Case]) -> io::Result<()> {
    for (name, options, level, number, expected) in cases {
        let socket = socket(family, kind)?;
        assert_ne!(int(&socket, *level, *number)?, *expected, "{name} before");
        options.apply(&socket)?;
        assert_eq!(int(&socket, *level, *number)?, *expected, "{name}");
    }
    Ok(())
}

#[test]
fn the_options_of_every_socket() -> io::Result<()> {
    // Twice of what was asked is what the kernel tells.
    let cases = [
        ("reuse_address", options().reuse_address(true), ANY, libc::SO_REUSEADDR, 1),
        ("reuse_port", options().reuse_port(true), ANY, libc::SO_REUSEPORT, 1),
        ("recv_buffer_size", options().recv_buffer_size(20_000), ANY, libc::SO_RCVBUF, 40_000),
        ("send_buffer_size", options().send_buffer_size(30_000), ANY, libc::SO_SNDBUF, 60_000),
        ("out_of_band_inline", options().out_of_band_inline(true), ANY, libc::SO_OOBINLINE, 1),
        ("priority", options().priority(5), ANY, libc::SO_PRIORITY, 5),
        ("cpu_affinity", options().cpu_affinity(0), ANY, libc::SO_INCOMING_CPU, 0),
        ("keepalive", options().keepalive(true), ANY, libc::SO_KEEPALIVE, 1),
        ("other", options().other(ANY, libc::SO_RCVLOWAT, 9), ANY, libc::SO_RCVLOWAT, 9),
    ];
    each_is_read_back(libc::AF_INET, libc::SOCK_STREAM, &cases)?;

    let socket = TcpListener::bind("127.0.0.1:0")?;
    options().bind_device("lo").apply(&socket)?;
    assert_eq!(read(&socket, ANY, libc::SO_BINDTODEVICE)?, b"lo\0");
    Ok(())
}

/// Without the right to them the kernel says so, which it does only after it knew the option. As root of a namespace the values are read back:
/// `unshare -rn cargo test --offline -p gatotkaca-snap-core --test reactor options`.
#[test]
fn the_options_that_need_a_right() -> io::Result<()> {
    for (name, options, level, number, expected) in [
        ("mark", options().mark(0x8000_0001), ANY, libc::SO_MARK, 0x8000_0001_u32 as c_int),
        ("busy_poll", options().busy_poll(Duration::from_micros(60)), ANY, libc::SO_BUSY_POLL, 60),
        ("ip_transparent_v4", options().ip_transparent_v4(true), IP, libc::IP_TRANSPARENT, 1),
        ("ip_transparent_v6", options().ip_transparent_v6(true), V6, libc::IPV6_TRANSPARENT, 1),
    ] {
        let socket = socket(if level == V6 { libc::AF_INET6 } else { libc::AF_INET }, libc::SOCK_STREAM)?;
        assert_ne!(int(&socket, level, number)?, expected, "{name} before");
        match options.apply(&socket).map_err(io::Error::from) {
            Ok(()) => assert_eq!(int(&socket, level, number)?, expected, "{name}"),
            Err(error) => assert_eq!(error.raw_os_error(), Some(libc::EPERM), "{name}"),
        }
    }
    Ok(())
}

#[test]
fn the_options_of_ip() -> io::Result<()> {
    let v4 = [
        ("ttl_v4", options().ttl_v4(9), IP, libc::IP_TTL, 9),
        ("min_ttl_v4", options().min_ttl_v4(8), IP, libc::IP_MINTTL, 8),
        ("tos_v4", options().tos_v4(0x10), IP, libc::IP_TOS, 0x10),
        ("freebind_v4", options().freebind_v4(true), IP, libc::IP_FREEBIND, 1),
    ];
    each_is_read_back(libc::AF_INET, libc::SOCK_STREAM, &v4)?;
    let v6 = [
        ("unicast_hops_v6", options().unicast_hops_v6(7), V6, libc::IPV6_UNICAST_HOPS, 7),
        ("min_hopcount_v6", options().min_hopcount_v6(6), V6, libc::IPV6_MINHOPCOUNT, 6),
        ("tclass_v6", options().tclass_v6(0x20), V6, libc::IPV6_TCLASS, 0x20),
        ("only_v6", options().only_v6(true), V6, libc::IPV6_V6ONLY, 1),
        ("freebind_v6", options().freebind_v6(true), V6, libc::IPV6_FREEBIND, 1),
    ];
    each_is_read_back(libc::AF_INET6, libc::SOCK_STREAM, &v6)?;
    each_is_read_back(libc::AF_INET, libc::SOCK_DGRAM, &[("recv_tos_v4", options().recv_tos_v4(true), IP, libc::IP_RECVTOS, 1)])?;
    let messages = [
        ("recv_tclass_v6", options().recv_tclass_v6(true), V6, libc::IPV6_RECVTCLASS, 1),
        ("recv_hoplimit_v6", options().recv_hoplimit_v6(true), V6, libc::IPV6_RECVHOPLIMIT, 1),
    ];
    each_is_read_back(libc::AF_INET6, libc::SOCK_DGRAM, &messages)
}

#[test]
fn the_options_of_tcp() -> io::Result<()> {
    let time = Duration::from_millis;
    let cases = [
        ("tcp_nodelay", options().tcp_nodelay(true), TCP, libc::TCP_NODELAY, 1),
        ("tcp_cork", options().tcp_cork(true), TCP, libc::TCP_CORK, 1),
        // It is on to begin with.
        ("tcp_quickack", options().tcp_quickack(false), TCP, libc::TCP_QUICKACK, 0),
        ("tcp_keepalive_time", options().tcp_keepalive_time(time(10_001)), TCP, libc::TCP_KEEPIDLE, 11),
        ("tcp_keepalive_interval", options().tcp_keepalive_interval(time(3000)), TCP, libc::TCP_KEEPINTVL, 3),
        ("tcp_keepalive_retries", options().tcp_keepalive_retries(4), TCP, libc::TCP_KEEPCNT, 4),
        ("tcp_user_timeout", options().tcp_user_timeout(time(1234)), TCP, libc::TCP_USER_TIMEOUT, 1234),
        ("tcp_mss", options().tcp_mss(1000), TCP, libc::TCP_MAXSEG, 1000),
        ("tcp_notsent_lowat", options().tcp_notsent_lowat(16_384), TCP, libc::TCP_NOTSENT_LOWAT, 16_384),
        ("tcp_thin_linear_timeouts", options().tcp_thin_linear_timeouts(true), TCP, libc::TCP_THIN_LINEAR_TIMEOUTS, 1),
        // The kernel counts it in tries, of which the first lasts a second.
        ("tcp_defer_accept", options().tcp_defer_accept(time(900)), TCP, libc::TCP_DEFER_ACCEPT, 1),
    ];
    each_is_read_back(libc::AF_INET, libc::SOCK_STREAM, &cases)?;

    // `reno` is a part of every kernel.
    let socket = socket(libc::AF_INET, libc::SOCK_STREAM)?;
    options().tcp_congestion("reno").apply(&socket)?;
    assert!(read(&socket, TCP, libc::TCP_CONGESTION)?.starts_with(b"reno\0"));
    let unknown = options().tcp_congestion("no-such").apply(&socket).map_err(io::Error::from);
    assert_eq!(unknown.err().and_then(|error| error.raw_os_error()), Some(libc::ENOENT));
    Ok(())
}

#[test]
fn the_options_of_udp_and_unix() -> io::Result<()> {
    let v4 = [
        ("broadcast", options().broadcast(true), ANY, libc::SO_BROADCAST, 1),
        ("udp_segment", options().udp_segment(1200), UDP, libc::UDP_SEGMENT, 1200),
        ("multicast_ttl_v4", options().multicast_ttl_v4(3), IP, libc::IP_MULTICAST_TTL, 3),
        ("multicast_loop_v4", options().multicast_loop_v4(false), IP, libc::IP_MULTICAST_LOOP, 0),
        ("multicast_all_v4", options().multicast_all_v4(false), IP, libc::IP_MULTICAST_ALL, 0),
    ];
    each_is_read_back(libc::AF_INET, libc::SOCK_DGRAM, &v4)?;
    let v6 = [
        ("multicast_if_v6", options().multicast_if_v6(1), V6, libc::IPV6_MULTICAST_IF, 1),
        ("multicast_hops_v6", options().multicast_hops_v6(4), V6, libc::IPV6_MULTICAST_HOPS, 4),
        ("multicast_loop_v6", options().multicast_loop_v6(false), V6, libc::IPV6_MULTICAST_LOOP, 0),
        // `libc` does not have it for this target: `linux/in6.h`.
        ("multicast_all_v6", options().multicast_all_v6(false), V6, 29, 0),
    ];
    each_is_read_back(libc::AF_INET6, libc::SOCK_DGRAM, &v6)?;
    let unix = [
        ("passcred", options().passcred(true), ANY, libc::SO_PASSCRED, 1),
        // Nor this one: `asm-generic/socket.h`.
        ("passpidfd", options().passpidfd(true), ANY, 76, 1),
    ];
    each_is_read_back(libc::AF_UNIX, libc::SOCK_DGRAM, &unix)
}

#[test]
fn times_are_those_of_the_standard_library() -> io::Result<()> {
    let socket = UdpSocket::bind("127.0.0.1:0")?;
    let (short, long) = (Duration::from_millis(1500), Duration::from_secs(20));
    options().recv_timeout(short).send_timeout(long).apply(&socket)?;
    // The kernel counts in ticks of up to 10 ms.
    let near = |time: Option<Duration>, wanted: Duration| time.is_some_and(|time| time.abs_diff(wanted) <= Duration::from_millis(10));
    assert!(near(socket.read_timeout()?, short) && near(socket.write_timeout()?, long));
    options().recv_timeout(Duration::MAX).apply(&socket)?;
    assert_eq!(socket.read_timeout()?, None);

    for (linger, onoff, seconds) in [(Linger::For(short), 1, 2), (Linger::For(Duration::ZERO), 1, 0), (Linger::Off, 0, 0)] {
        options().linger(linger).apply(&socket)?;
        let expected = [onoff, seconds].map(c_int::to_ne_bytes).concat();
        assert_eq!(read(&socket, ANY, libc::SO_LINGER)?, expected, "{linger:?}");
    }
    Ok(())
}

/// Whether a message to `group` arrives at `receiver`. One that is sent straight to it afterwards says when to stop waiting.
fn arrives(sender: &UdpSocket, receiver: &UdpSocket, group: Ipv4Addr, home: Ipv4Addr) -> io::Result<bool> {
    let port = receiver.local_addr()?.port();
    receiver.set_read_timeout(Some(Duration::from_secs(5)))?;
    sender.send_to(b"group", (group, port))?;
    sender.send_to(b"end", (home, port))?;
    let mut buf = [0; 8];
    let mut came = false;
    loop {
        let len = receiver.recv(&mut buf)?;
        match &buf[..len] {
            b"end" => return Ok(came),
            message => came |= message == b"group",
        }
    }
}

#[test]
fn groups_are_joined_and_left() -> io::Result<()> {
    let (home, any) = (Ipv4Addr::LOCALHOST, Ipv4Addr::UNSPECIFIED);
    let sender = UdpSocket::bind((home, 0))?;
    // SAFETY: a plain call with a text that ends with a zero.
    let lo = unsafe { libc::if_nametoindex(c"lo".as_ptr()) };
    for (number, interface) in [Interface::Address(home), Interface::Index(lo)].into_iter().enumerate() {
        let group = Ipv4Addr::new(239, 255, 71, number as u8 + 1);
        options().multicast_if_v4(interface).apply(&sender)?;
        // Without `multicast_all_v4(false)` it would also get what others on this machine joined.
        let receiver = UdpSocket::bind((any, 0))?;
        options().multicast_all_v4(false).apply(&receiver)?;
        assert!(!arrives(&sender, &receiver, group, home)?, "{interface:?}: not joined yet");
        options().join_multicast_v4(group, interface).apply(&receiver)?;
        assert!(arrives(&sender, &receiver, group, home)?, "{interface:?}: joined");
        options().leave_multicast_v4(group, interface).apply(&receiver)?;
        assert!(!arrives(&sender, &receiver, group, home)?, "{interface:?}: left");
    }

    // Only from one sender.
    let (group, stranger) = (Ipv4Addr::new(232, 71, 0, 1), Ipv4Addr::new(127, 0, 0, 2));
    let receiver = UdpSocket::bind((any, 0))?;
    options().multicast_all_v4(false).join_ssm_v4(group, stranger, home).apply(&receiver)?;
    assert!(!arrives(&sender, &receiver, group, home)?, "of another sender");
    options().join_ssm_v4(group, home, home).apply(&receiver)?;
    assert!(arrives(&sender, &receiver, group, home)?, "of this one");
    options().leave_ssm_v4(group, home, home).apply(&receiver)?;
    assert!(!arrives(&sender, &receiver, group, home)?, "of this one no longer");

    // The loopback interface has no route for groups of IPv6, so ask the kernel who joined.
    let group = Ipv6Addr::new(0xff01, 0, 0, 0, 0, 0, 0, 0x7171);
    let joined = || -> io::Result<bool> {
        let hex: String = group.octets().iter().map(|byte| format!("{byte:02x}")).collect();
        let groups = std::fs::read_to_string("/proc/self/net/igmp6")?;
        Ok(groups.lines().any(|line| line.split_whitespace().take(3).eq([lo.to_string().as_str(), "lo", &hex])))
    };
    let receiver = UdpSocket::bind((Ipv6Addr::LOCALHOST, 0))?;
    assert!(!joined()?, "not joined yet");
    options().join_multicast_v6(group, lo).apply(&receiver)?;
    assert!(joined()?, "joined");
    options().leave_multicast_v6(group, lo).apply(&receiver)?;
    assert!(!joined()?, "left");
    Ok(())
}

#[test]
fn they_are_set_in_order_up_to_the_first_that_is_refused() -> io::Result<()> {
    // The type of service sets the priority: the later one holds.
    let priority = |options: SocketOptions| -> io::Result<c_int> {
        let socket = socket(libc::AF_INET, libc::SOCK_DGRAM)?;
        options.apply(&socket)?;
        int(&socket, ANY, libc::SO_PRIORITY)
    };
    assert_eq!(priority(options().tos_v4(0x10).priority(3))?, 3);
    assert_ne!(priority(options().priority(3).tos_v4(0x10))?, 3);

    let socket = UnixDatagram::unbound()?;
    let before = int(&socket, ANY, libc::SO_SNDBUF)?;
    let list = options().passcred(true).tcp_nodelay(true).send_buffer_size(10_000);
    let Err(refused) = list.apply(&socket) else { panic!("no error") };
    assert_eq!(refused.option(), "TCP_NODELAY");
    assert_eq!(refused.to_string(), format!("the option TCP_NODELAY was refused: {}", io::Error::from_raw_os_error(libc::EOPNOTSUPP)));
    assert_eq!(io::Error::from(refused).raw_os_error(), Some(libc::EOPNOTSUPP));
    assert_eq!((int(&socket, ANY, libc::SO_PASSCRED)?, int(&socket, ANY, libc::SO_SNDBUF)?), (1, before));

    // What would become another value does not reach the kernel.
    for (name, wrong) in [
        ("SO_RCVBUF", options().recv_buffer_size(u32::MAX)),
        ("SO_BINDTODEVICE", options().bind_device("lo\0")),
        ("SO_RCVTIMEO", options().recv_timeout(Duration::ZERO)),
        ("IP_ADD_MEMBERSHIP", options().join_multicast_v4(Ipv4Addr::new(239, 1, 1, 1), Interface::Index(u32::MAX))),
    ] {
        let Err(refused) = wrong.apply(&socket) else { panic!("no error for {name}") };
        assert_eq!(refused.option(), name);
        let error = io::Error::from(refused);
        assert_eq!((error.kind(), error.raw_os_error()), (io::ErrorKind::InvalidInput, None), "{name}");
    }
    Ok(())
}

/// Whether it is there, or the error of the kernel.
fn errno<T>(result: io::Result<T>) -> Result<(), Option<i32>> {
    result.map(drop).map_err(|error| error.raw_os_error())
}

fn ip(addr: &str) -> SocketAddr {
    addr.parse().unwrap_or_else(|_| panic!("{addr} is no address"))
}

/// These do nothing for a socket that is already bound.
#[test]
fn whoever_binds_sets_them_before() -> io::Result<()> {
    let (home, shared) = (ip("127.0.0.1:0"), options().reuse_port(true));
    let tcp = listen_tcp(home, &shared, None)?;
    listen_tcp(tcp.local_addr()?, &shared, None)?;
    assert_eq!(errno(listen_tcp(tcp.local_addr()?, &options(), None)), Err(Some(libc::EADDRINUSE)));
    let udp = bind_udp(home, &shared)?;
    bind_udp(udp.local_addr()?, &shared)?;
    assert_eq!(errno(bind_udp(udp.local_addr()?, &options())), Err(Some(libc::EADDRINUSE)));

    // The port of IPv4 stays free. Another process may hold the ephemeral port that IPv6 chose, so try again there.
    let mut tries = 0;
    loop {
        let v6 = listen_tcp(ip("[::]:0"), &options().only_v6(true), None)?;
        match listen_tcp((Ipv4Addr::UNSPECIFIED, v6.local_addr()?.port()).into(), &options(), None) {
            Ok(_) => break,
            Err(error) if error.raw_os_error() == Some(libc::EADDRINUSE) && tries < 16 => tries += 1,
            Err(error) => return Err(error),
        }
    }
    let nowhere = ip("192.0.2.1:0");
    bind_udp(nowhere, &options().freebind_v4(true))?;
    assert_eq!(errno(bind_udp(nowhere, &options())), Err(Some(libc::EADDRNOTAVAIL)));

    // The caller has the last word on what std sets.
    let strict = listen_tcp(home, &options().reuse_address(false), None)?;
    assert_eq!((int(&strict, ANY, libc::SO_REUSEADDR)?, int(&tcp, ANY, libc::SO_REUSEADDR)?), (0, 1));
    Ok(())
}

/// How a socket was made: whether its address can be used again at once, whether it listens and for how many connections, whether it is closed
/// on `exec`, and whether it blocks.
fn made_as(socket: &impl AsFd) -> io::Result<[c_int; 5]> {
    let fd = socket.as_fd().as_raw_fd();
    let flag = |number| read(socket, ANY, number).map(|bytes| c_int::from(bytes[0]));
    // A TCP listener has its limit in `tcpi_sacked`, 28 bytes from the start. Others have no such option.
    let waiting = read(socket, TCP, libc::TCP_INFO).map_or(0, |info| c_int::from_ne_bytes([info[28], info[29], info[30], info[31]]));
    // SAFETY: plain calls on an open file.
    let (on_exec, flags) = unsafe { (libc::fcntl(fd, libc::F_GETFD), libc::fcntl(fd, libc::F_GETFL)) };
    Ok([flag(libc::SO_REUSEADDR)?, flag(libc::SO_ACCEPTCONN)?, waiting, on_exec, flags & libc::O_NONBLOCK])
}

/// With an option the steps of std's `bind` are ours: they leave the same.
#[test]
fn a_socket_with_options_is_made_as_in_std() -> io::Result<()> {
    let (home, some) = (ip("127.0.0.1:0"), options().linger(Linger::Off));
    assert_eq!(made_as(&listen_tcp(home, &some, None)?)?, made_as(&TcpListener::bind(home)?)?);
    assert_eq!(made_as(&bind_udp(home, &some)?)?, made_as(&UdpSocket::bind(home)?)?);
    let unnamed = UnixSocketAddr::from_pathname("")?;
    assert_eq!(made_as(&listen_unix(&unnamed, &some, None)?)?, made_as(&UnixListener::bind_addr(&unnamed)?)?);
    let datagram = bind_unix_datagram(&unnamed, &some)?;
    assert_eq!(made_as(&datagram)?, made_as(&UnixDatagram::bind_addr(&unnamed)?)?);
    // Linux gives one without a name a name of its own.
    assert!(datagram.local_addr()?.as_abstract_name().is_some());

    // What is to be connected, or was accepted, does not block, which takes no call of its own.
    let connected = [0, 0, 0, libc::FD_CLOEXEC, libc::O_NONBLOCK];
    assert_eq!(made_as(&open_unix(&some)?)?, connected);
    let listener = TcpListener::bind(home)?;
    let client = TcpStream::connect(listener.local_addr()?)?;
    let (server, peer) = accept_tcp(&listener)?;
    assert_eq!((peer, server.peer_addr()?), (client.local_addr()?, client.local_addr()?));
    // The count of a TCP socket that does not listen says something else.
    for stream in [server, open_tcp(home, &some)?] {
        let [_, listens, _, on_exec, blocks] = made_as(&stream)?;
        assert_eq!([listens, on_exec, blocks], [0, libc::FD_CLOEXEC, libc::O_NONBLOCK]);
    }
    let listener = TcpListener::bind("[::1]:0")?;
    let client = TcpStream::connect(listener.local_addr()?)?;
    assert_eq!(accept_tcp(&listener)?.1, client.local_addr()?);
    Ok(())
}

#[test]
fn a_full_unix_listener_would_block_and_the_socket_can_be_tried_again() -> io::Result<()> {
    let name = UnixSocketAddr::from_abstract_name(format!("snap-full-{}", std::process::id()))?;
    let listener = listen_unix(&name, &options(), Some(0))?;
    let first = open_unix(&options())?;
    start_unix(&first, &name)?;
    let second = open_unix(&options())?;
    for _ in 0..2 {
        assert_eq!(errno(start_unix(&second, &name)), Err(Some(libc::EAGAIN)));
    }
    listener.accept()?;
    start_unix(&second, &name)?;
    assert_eq!(second.peer_addr()?.as_abstract_name(), name.as_abstract_name());
    Ok(())
}
