//! A list of options is data that whoever sets it can take apart. That each reaches the system is tested in `io`.

use std::error::Error;
use std::io;
use std::net::Ipv4Addr;
use std::time::Duration;

use adaptif_gatotkaca_snap_contracts::socket::{
    GeneralOption, Interface, Linger, Refused, SocketOption, SocketOptions, TcpOption, UdpOption, UnixOption,
};

#[test]
fn a_list_keeps_its_order_and_what_was_named_twice() {
    let time = Duration::from_millis(1500);
    let options = SocketOptions::new()
        .linger(Linger::For(time))
        .tcp_nodelay(true)
        .join_multicast_v4(Ipv4Addr::new(239, 1, 2, 3), Interface::Index(4))
        .tcp_nodelay(false)
        .bind_device("lo")
        .tcp_congestion("reno")
        .passcred(true)
        .other(1, 2, 3);
    let expected = [
        ("SO_LINGER", SocketOption::General(GeneralOption::Linger(Linger::For(time)))),
        ("TCP_NODELAY", SocketOption::Tcp(TcpOption::Nodelay(true))),
        ("IP_ADD_MEMBERSHIP", SocketOption::Udp(UdpOption::JoinV4(Ipv4Addr::new(239, 1, 2, 3), Interface::Index(4)))),
        ("TCP_NODELAY", SocketOption::Tcp(TcpOption::Nodelay(false))),
        ("SO_BINDTODEVICE", SocketOption::General(GeneralOption::BindDevice("lo".into()))),
        ("TCP_CONGESTION", SocketOption::Tcp(TcpOption::Congestion("reno".into()))),
        ("SO_PASSCRED", SocketOption::Unix(UnixOption::Passcred(true))),
        ("other", SocketOption::Other { level: 1, number: 2, value: 3 }),
    ];
    let seen: Vec<_> = options.list().iter().map(|option| (option.name(), option.clone())).collect();
    assert_eq!(seen, expected);
    assert!(!options.is_empty() && SocketOptions::new().is_empty());
}

#[test]
fn one_that_is_refused_says_which_and_becomes_the_error_of_the_system() {
    let options = SocketOptions::new().reuse_port(true);
    let refused = Refused::new(&options.list()[0], io::ErrorKind::Unsupported.into());
    assert_eq!(refused.option(), "SO_REUSEPORT");
    assert_eq!(refused.to_string(), "the option SO_REUSEPORT was refused: unsupported");
    assert!(refused.source().is_some());
    assert_eq!(io::Error::from(refused).kind(), io::ErrorKind::Unsupported);
}
