//! Setting the options of `contracts::socket`: their numbers and the bytes of their values, on each system.
//!
//! Each kind of option has a `match` that names them all, so one that is added to the contracts does not compile until it is here. What a system does
//! not have, or where it was not looked up, is `Unsupported`.

use std::io;
use std::mem::ManuallyDrop;
use std::net::TcpStream;
use std::time::Duration;

use adaptif_gatotkaca_snap_contracts::error::SnapError;
use adaptif_gatotkaca_snap_contracts::socket::{Refused, SocketOptions};

/// What an option can be set on: every socket.
#[cfg(unix)]
pub use std::os::fd::AsFd as AsSocketHandle;
#[cfg(windows)]
pub use std::os::windows::io::AsSocket as AsSocketHandle;

/// Sets [`SocketOptions`] on a socket: one of std's, of snap's, or any other.
pub trait ApplyOptions {
    /// Sets them in the order they were named. At the first that is refused it ends: those before it are set then, and those behind it are not.
    ///
    /// Limits of time are for blocking calls. A socket of snap that exists already takes them with `set_read_timeout` and `set_write_timeout`.
    ///
    /// # Errors
    ///
    /// Which option was refused, with the system's error, `InvalidInput` for a value that cannot be right, or `Unsupported`.
    fn apply(&self, socket: &impl AsSocketHandle) -> Result<(), Refused>;
}

impl ApplyOptions for SocketOptions {
    fn apply(&self, socket: &impl AsSocketHandle) -> Result<(), Refused> {
        self.list().iter().try_for_each(|option| imp::set(socket, option).map_err(|error| Refused::new(option, error)))
    }
}

/// How long a blocking receive and a blocking send of a socket would wait, as the system has noted it. `None`: as long as it takes.
///
/// # Errors
///
/// The system's error.
pub fn time_limits(socket: &impl AsSocketHandle) -> io::Result<(Option<Duration>, Option<Duration>)> {
    // Of every socket std asks the same.
    // SAFETY: the borrow keeps it open, and `ManuallyDrop` never closes it.
    #[cfg(unix)]
    let any = unsafe {
        use std::os::fd::{AsRawFd, FromRawFd};
        ManuallyDrop::new(TcpStream::from_raw_fd(socket.as_fd().as_raw_fd()))
    };
    // SAFETY: as above.
    #[cfg(windows)]
    let any = unsafe {
        use std::os::windows::io::{AsRawSocket, FromRawSocket};
        ManuallyDrop::new(TcpStream::from_raw_socket(socket.as_socket().as_raw_socket()))
    };
    Ok((any.read_timeout()?, any.write_timeout()?))
}

/// Any other value would be read as another than the caller's.
fn invalid<T>() -> io::Result<T> {
    Err(SnapError::InvalidArgument.into())
}

/// Where an option is not known, `SO_REUSEPORT` on Windows for example. Linux has them all.
#[cfg_attr(target_os = "linux", allow(dead_code))]
fn unsupported() -> io::Result<()> {
    Err(SnapError::Unsupported.into())
}

/// A number that the system reads with a sign: a larger one would be negative.
fn number(value: u32) -> io::Result<i32> {
    i32::try_from(value).or_else(|_| invalid())
}

/// The time in units of `unit`, rounded up, since a short time is not none. The longest instead of a longer one.
fn units(time: Duration, unit: Duration) -> i32 {
    i32::try_from(time.as_nanos().div_ceil(unit.as_nanos())).unwrap_or(i32::MAX)
}

const SECOND: Duration = Duration::from_secs(1);
const MILLISECOND: Duration = Duration::from_millis(1);

#[cfg(unix)]
// What only Linux has leaves its values unused elsewhere.
#[cfg_attr(not(target_os = "linux"), allow(unused_variables, unused_imports, dead_code))]
mod imp {
    use std::ffi::{OsStr, c_int};
    use std::io;
    use std::mem;
    use std::net::{Ipv4Addr, Ipv6Addr};
    use std::os::fd::{AsFd, AsRawFd, RawFd};
    use std::os::unix::ffi::OsStrExt;
    use std::time::Duration;

    use adaptif_gatotkaca_snap_contracts::socket::{
        GeneralOption, Interface, IpOption, Linger, SocketOption, TcpOption, UdpOption, UnixOption,
    };
    use libc::{IPPROTO_IP, IPPROTO_IPV6, IPPROTO_TCP, IPPROTO_UDP, SOL_SOCKET};

    #[allow(unused_imports)]
    use super::unsupported;
    use super::{MILLISECOND, SECOND, invalid, number, units};

    /// The longest name of an interface or of a way to control congestion, without the zero at its end (`IFNAMSIZ`, `TCP_CA_NAME_MAX`). The kernel
    /// cuts a longer one, and could so find another.
    const LONGEST_NAME: usize = 15;

    /// An option of Linux alone.
    macro_rules! linux {
        ($set:expr) => {{
            #[cfg(target_os = "linux")]
            {
                $set
            }
            #[cfg(not(target_os = "linux"))]
            {
                unsupported()
            }
        }};
    }

    /// One whose number and struct `libc` has on the systems that snap is checked for. On the others it may be there, too: that was not looked up.
    macro_rules! common {
        ($set:expr) => {{
            #[cfg(any(target_os = "linux", target_vendor = "apple", target_os = "freebsd"))]
            {
                $set
            }
            #[cfg(not(any(target_os = "linux", target_vendor = "apple", target_os = "freebsd")))]
            {
                unsupported()
            }
        }};
    }

    pub(super) fn set(socket: &impl AsFd, option: &SocketOption) -> io::Result<()> {
        let socket = Fd(socket.as_fd().as_raw_fd());
        match option {
            SocketOption::General(option) => socket.general(option),
            SocketOption::Ip(option) => socket.ip(option),
            SocketOption::Tcp(option) => socket.tcp(option),
            SocketOption::Udp(option) => socket.udp(option),
            SocketOption::Unix(option) => socket.unix(option),
            SocketOption::Other { level, number, value } => socket.int(*level, *number, *value),
        }
    }

    /// A socket that a borrow keeps open.
    #[derive(Clone, Copy)]
    struct Fd(RawFd);

    impl Fd {
        fn bytes(self, level: c_int, number: c_int, value: &[u8]) -> io::Result<()> {
            // SAFETY: any bytes are as good as any others to the system.
            unsafe { self.raw(level, number, value.as_ptr(), value.len()) }
        }

        fn value<T: Copy>(self, level: c_int, number: c_int, value: T) -> io::Result<()> {
            // SAFETY: a pointer to a live value, with its own size.
            unsafe { self.raw(level, number, (&raw const value).cast(), mem::size_of::<T>()) }
        }

        /// # Safety
        /// `len` bytes may be read at `value`.
        unsafe fn raw(self, level: c_int, number: c_int, value: *const u8, len: usize) -> io::Result<()> {
            // The longest value has 20 bytes: nothing is cut.
            // SAFETY: the caller's contract. The system keeps nothing of it.
            let result = unsafe { libc::setsockopt(self.0, level, number, value.cast(), len as libc::socklen_t) };
            if result == 0 { Ok(()) } else { Err(io::Error::last_os_error()) }
        }

        fn int(self, level: c_int, number: c_int, value: c_int) -> io::Result<()> {
            self.value(level, number, value)
        }

        fn flag(self, level: c_int, number: c_int, on: bool) -> io::Result<()> {
            self.int(level, number, c_int::from(on))
        }

        fn number(self, level: c_int, option: c_int, value: u32) -> io::Result<()> {
            self.int(level, option, number(value)?)
        }

        /// Zero is no limit for the system, so the caller cannot mean it; that is `Duration::MAX`.
        fn limit(self, number: c_int, time: Duration) -> io::Result<()> {
            if time.is_zero() {
                return invalid();
            }
            let micros = if time == Duration::MAX { 0 } else { time.as_nanos().div_ceil(1000) };
            let limit = libc::timeval {
                // The longest instead of a longer one.
                tv_sec: libc::time_t::try_from(micros / 1_000_000).unwrap_or(libc::time_t::MAX),
                // Less than a million: it fits, whatever its type is.
                tv_usec: (micros % 1_000_000) as _,
            };
            self.value(SOL_SOCKET, number, limit)
        }

        fn name(self, level: c_int, number: c_int, name: &OsStr) -> io::Result<()> {
            let bytes = name.as_bytes();
            // A zero would end it early, and so name another.
            if bytes.len() > LONGEST_NAME || bytes.contains(&0) { invalid() } else { self.bytes(level, number, bytes) }
        }

        fn general(self, option: &GeneralOption) -> io::Result<()> {
            /// macOS counts `SO_LINGER` in ticks.
            #[cfg(target_vendor = "apple")]
            const LINGER: c_int = libc::SO_LINGER_SEC;
            #[cfg(not(target_vendor = "apple"))]
            const LINGER: c_int = libc::SO_LINGER;
            match option {
                GeneralOption::ReuseAddress(on) => self.flag(SOL_SOCKET, libc::SO_REUSEADDR, *on),
                #[cfg(any(target_os = "solaris", target_os = "illumos"))]
                GeneralOption::ReusePort(_) => unsupported(),
                #[cfg(not(any(target_os = "solaris", target_os = "illumos")))]
                GeneralOption::ReusePort(on) => self.flag(SOL_SOCKET, libc::SO_REUSEPORT, *on),
                GeneralOption::RecvBufferSize(bytes) => self.number(SOL_SOCKET, libc::SO_RCVBUF, *bytes),
                GeneralOption::SendBufferSize(bytes) => self.number(SOL_SOCKET, libc::SO_SNDBUF, *bytes),
                GeneralOption::RecvTimeout(time) => self.limit(libc::SO_RCVTIMEO, *time),
                GeneralOption::SendTimeout(time) => self.limit(libc::SO_SNDTIMEO, *time),
                GeneralOption::Linger(linger) => {
                    let (on, time) = match linger {
                        Linger::Off => (0, Duration::ZERO),
                        Linger::For(time) => (1, *time),
                    };
                    self.value(SOL_SOCKET, LINGER, libc::linger { l_onoff: on, l_linger: units(time, SECOND) })
                }
                GeneralOption::OutOfBandInline(on) => self.flag(SOL_SOCKET, libc::SO_OOBINLINE, *on),
                GeneralOption::Priority(priority) => linux!(self.number(SOL_SOCKET, libc::SO_PRIORITY, *priority)),
                GeneralOption::Mark(mark) => linux!(self.value(SOL_SOCKET, libc::SO_MARK, *mark)),
                GeneralOption::BindDevice(interface) => linux!(self.name(SOL_SOCKET, libc::SO_BINDTODEVICE, interface)),
                GeneralOption::CpuAffinity(cpu) => linux!(self.number(SOL_SOCKET, libc::SO_INCOMING_CPU, *cpu)),
                GeneralOption::BusyPoll(time) => {
                    linux!(self.int(SOL_SOCKET, libc::SO_BUSY_POLL, units(*time, Duration::from_micros(1))))
                }
            }
        }

        fn ip(self, option: &IpOption) -> io::Result<()> {
            match option {
                IpOption::TtlV4(hops) => self.number(IPPROTO_IP, libc::IP_TTL, *hops),
                IpOption::UnicastHopsV6(hops) => self.number(IPPROTO_IPV6, libc::IPV6_UNICAST_HOPS, *hops),
                IpOption::MinTtlV4(hops) => linux!(self.number(IPPROTO_IP, libc::IP_MINTTL, *hops)),
                IpOption::MinHopcountV6(hops) => linux!(self.number(IPPROTO_IPV6, libc::IPV6_MINHOPCOUNT, *hops)),
                IpOption::TosV4(tos) => common!(self.number(IPPROTO_IP, libc::IP_TOS, *tos)),
                IpOption::TclassV6(class) => common!(self.number(IPPROTO_IPV6, libc::IPV6_TCLASS, *class)),
                IpOption::OnlyV6(on) => self.flag(IPPROTO_IPV6, libc::IPV6_V6ONLY, *on),
                IpOption::FreebindV4(on) => linux!(self.flag(IPPROTO_IP, libc::IP_FREEBIND, *on)),
                IpOption::FreebindV6(on) => linux!(self.flag(IPPROTO_IPV6, libc::IPV6_FREEBIND, *on)),
                IpOption::TransparentV4(on) => linux!(self.flag(IPPROTO_IP, libc::IP_TRANSPARENT, *on)),
                IpOption::TransparentV6(on) => linux!(self.flag(IPPROTO_IPV6, libc::IPV6_TRANSPARENT, *on)),
                IpOption::RecvTosV4(on) => common!(self.flag(IPPROTO_IP, libc::IP_RECVTOS, *on)),
                IpOption::RecvTclassV6(on) => common!(self.flag(IPPROTO_IPV6, libc::IPV6_RECVTCLASS, *on)),
                IpOption::RecvHoplimitV6(on) => common!(self.flag(IPPROTO_IPV6, libc::IPV6_RECVHOPLIMIT, *on)),
            }
        }

        fn tcp(self, option: &TcpOption) -> io::Result<()> {
            #[cfg(target_vendor = "apple")]
            const KEEPALIVE_TIME: c_int = libc::TCP_KEEPALIVE;
            #[cfg(any(target_os = "linux", target_os = "freebsd"))]
            const KEEPALIVE_TIME: c_int = libc::TCP_KEEPIDLE;
            match option {
                TcpOption::Nodelay(on) => self.flag(IPPROTO_TCP, libc::TCP_NODELAY, *on),
                TcpOption::Cork(on) => linux!(self.flag(IPPROTO_TCP, libc::TCP_CORK, *on)),
                TcpOption::Quickack(on) => linux!(self.flag(IPPROTO_TCP, libc::TCP_QUICKACK, *on)),
                TcpOption::Keepalive(on) => self.flag(SOL_SOCKET, libc::SO_KEEPALIVE, *on),
                TcpOption::KeepaliveTime(time) => common!(self.int(IPPROTO_TCP, KEEPALIVE_TIME, units(*time, SECOND))),
                TcpOption::KeepaliveInterval(time) => common!(self.int(IPPROTO_TCP, libc::TCP_KEEPINTVL, units(*time, SECOND))),
                TcpOption::KeepaliveRetries(count) => common!(self.number(IPPROTO_TCP, libc::TCP_KEEPCNT, *count)),
                TcpOption::UserTimeout(time) => linux!(self.int(IPPROTO_TCP, libc::TCP_USER_TIMEOUT, units(*time, MILLISECOND))),
                TcpOption::Congestion(name) => linux!(self.name(IPPROTO_TCP, libc::TCP_CONGESTION, OsStr::new(name))),
                TcpOption::Mss(bytes) => common!(self.number(IPPROTO_TCP, libc::TCP_MAXSEG, *bytes)),
                TcpOption::NotsentLowat(bytes) => linux!(self.value(IPPROTO_TCP, libc::TCP_NOTSENT_LOWAT, *bytes)),
                TcpOption::ThinLinearTimeouts(on) => linux!(self.flag(IPPROTO_TCP, libc::TCP_THIN_LINEAR_TIMEOUTS, *on)),
                TcpOption::DeferAccept(time) => linux!(self.int(IPPROTO_TCP, libc::TCP_DEFER_ACCEPT, units(*time, SECOND))),
            }
        }

        fn udp(self, option: &UdpOption) -> io::Result<()> {
            #[cfg(target_os = "linux")]
            use libc::{IPV6_ADD_MEMBERSHIP as JOIN_V6, IPV6_DROP_MEMBERSHIP as LEAVE_V6};
            #[cfg(any(target_vendor = "apple", target_os = "freebsd"))]
            use libc::{IPV6_JOIN_GROUP as JOIN_V6, IPV6_LEAVE_GROUP as LEAVE_V6};
            /// `libc` does not have it for every target of Linux: `linux/in6.h`.
            #[cfg(target_os = "linux")]
            const IPV6_MULTICAST_ALL: c_int = 29;
            match option {
                UdpOption::Broadcast(on) => self.flag(SOL_SOCKET, libc::SO_BROADCAST, *on),
                UdpOption::Segment(bytes) => linux!(self.int(IPPROTO_UDP, libc::UDP_SEGMENT, c_int::from(*bytes))),
                UdpOption::JoinV4(group, at) => common!(self.value(IPPROTO_IP, libc::IP_ADD_MEMBERSHIP, group_v4(*group, *at)?)),
                UdpOption::LeaveV4(group, at) => common!(self.value(IPPROTO_IP, libc::IP_DROP_MEMBERSHIP, group_v4(*group, *at)?)),
                UdpOption::JoinSourceV4(group, source, at) => {
                    common!(self.value(IPPROTO_IP, libc::IP_ADD_SOURCE_MEMBERSHIP, from_source(*group, *source, *at)))
                }
                UdpOption::LeaveSourceV4(group, source, at) => {
                    common!(self.value(IPPROTO_IP, libc::IP_DROP_SOURCE_MEMBERSHIP, from_source(*group, *source, *at)))
                }
                UdpOption::JoinV6(group, at) => common!(self.value(IPPROTO_IPV6, JOIN_V6, group_v6(*group, *at)?)),
                UdpOption::LeaveV6(group, at) => common!(self.value(IPPROTO_IPV6, LEAVE_V6, group_v6(*group, *at)?)),
                UdpOption::InterfaceV4(at) => {
                    common!(self.value(IPPROTO_IP, libc::IP_MULTICAST_IF, group_v4(Ipv4Addr::UNSPECIFIED, *at)?))
                }
                UdpOption::InterfaceV6(at) => common!(self.number(IPPROTO_IPV6, libc::IPV6_MULTICAST_IF, *at)),
                UdpOption::TtlV4(hops) => common!(self.number(IPPROTO_IP, libc::IP_MULTICAST_TTL, *hops)),
                UdpOption::HopsV6(hops) => common!(self.number(IPPROTO_IPV6, libc::IPV6_MULTICAST_HOPS, *hops)),
                UdpOption::LoopV4(on) => common!(self.flag(IPPROTO_IP, libc::IP_MULTICAST_LOOP, *on)),
                UdpOption::LoopV6(on) => common!(self.flag(IPPROTO_IPV6, libc::IPV6_MULTICAST_LOOP, *on)),
                UdpOption::AllV4(on) => linux!(self.flag(IPPROTO_IP, libc::IP_MULTICAST_ALL, *on)),
                UdpOption::AllV6(on) => linux!(self.flag(IPPROTO_IPV6, IPV6_MULTICAST_ALL, *on)),
            }
        }

        fn unix(self, option: &UnixOption) -> io::Result<()> {
            /// Not in `libc`: `asm-generic/socket.h`. MIPS and SPARC have others, which were not looked up.
            #[cfg(target_os = "linux")]
            const SO_PASSPIDFD: c_int = 76;
            match option {
                UnixOption::Passcred(on) => linux!(self.flag(SOL_SOCKET, libc::SO_PASSCRED, *on)),
                #[cfg(any(target_arch = "mips", target_arch = "mips64", target_arch = "sparc", target_arch = "sparc64"))]
                UnixOption::Passpidfd(_) => unsupported(),
                #[cfg(not(any(target_arch = "mips", target_arch = "mips64", target_arch = "sparc", target_arch = "sparc64")))]
                UnixOption::Passpidfd(on) => linux!(self.flag(SOL_SOCKET, SO_PASSPIDFD, *on)),
            }
        }
    }

    #[cfg(any(target_os = "linux", target_vendor = "apple", target_os = "freebsd"))]
    fn in_addr(address: Ipv4Addr) -> libc::in_addr {
        libc::in_addr { s_addr: u32::from_ne_bytes(address.octets()) }
    }

    #[cfg(any(target_os = "linux", target_vendor = "apple", target_os = "freebsd"))]
    fn group_v4(group: Ipv4Addr, interface: Interface) -> io::Result<libc::ip_mreqn> {
        let (address, index) = match interface {
            Interface::Any => (Ipv4Addr::UNSPECIFIED, 0),
            Interface::Address(address) => (address, 0),
            Interface::Index(index) => (Ipv4Addr::UNSPECIFIED, number(index)?),
        };
        Ok(libc::ip_mreqn { imr_multiaddr: in_addr(group), imr_address: in_addr(address), imr_ifindex: index })
    }

    #[cfg(any(target_os = "linux", target_vendor = "apple", target_os = "freebsd"))]
    fn from_source(group: Ipv4Addr, source: Ipv4Addr, interface: Ipv4Addr) -> libc::ip_mreq_source {
        libc::ip_mreq_source { imr_multiaddr: in_addr(group), imr_sourceaddr: in_addr(source), imr_interface: in_addr(interface) }
    }

    #[cfg(any(target_os = "linux", target_vendor = "apple", target_os = "freebsd"))]
    fn group_v6(group: Ipv6Addr, interface: u32) -> io::Result<libc::ipv6_mreq> {
        // An `int` on some systems and without a sign on others.
        let index = number(interface)? as _;
        Ok(libc::ipv6_mreq { ipv6mr_multiaddr: libc::in6_addr { s6_addr: group.octets() }, ipv6mr_interface: index })
    }
}

#[cfg(windows)]
mod imp {
    use std::io;
    use std::mem;
    use std::net::{Ipv4Addr, Ipv6Addr};
    use std::os::windows::io::{AsRawSocket, AsSocket, RawSocket};
    use std::time::Duration;

    use adaptif_gatotkaca_snap_contracts::socket::{GeneralOption, Interface, IpOption, Linger, SocketOption, TcpOption, UdpOption};
    use windows_sys::Win32::Networking::WinSock::{
        self, IN_ADDR, IN_ADDR_0, IN6_ADDR, IN6_ADDR_0, IP_MREQ, IP_MREQ_SOURCE, IPV6_MREQ, SOL_SOCKET, WSAGetLastError,
    };

    use super::{MILLISECOND, SECOND, invalid, number, units, unsupported};

    const IP: i32 = WinSock::IPPROTO_IP;
    const V6: i32 = WinSock::IPPROTO_IPV6;
    const TCP: i32 = WinSock::IPPROTO_TCP;

    pub(super) fn set(socket: &impl AsSocket, option: &SocketOption) -> io::Result<()> {
        let socket = Handle(socket.as_socket().as_raw_socket());
        match option {
            SocketOption::General(option) => socket.general(option),
            SocketOption::Ip(option) => socket.ip(option),
            SocketOption::Tcp(option) => socket.tcp(option),
            SocketOption::Udp(option) => socket.udp(option),
            SocketOption::Unix(_) => unsupported(),
            SocketOption::Other { level, number, value } => socket.value(*level, *number, *value),
        }
    }

    /// A socket that a borrow keeps open.
    #[derive(Clone, Copy)]
    struct Handle(RawSocket);

    impl Handle {
        fn value<T: Copy>(self, level: i32, number: i32, value: T) -> io::Result<()> {
            // SAFETY: an open socket, and a pointer to a live value with its own size, which is 20 bytes at most.
            let result = unsafe { WinSock::setsockopt(self.0 as _, level, number, (&raw const value).cast(), mem::size_of::<T>() as i32) };
            if result == 0 {
                Ok(())
            } else {
                // SAFETY: only reads this thread's last error.
                Err(io::Error::from_raw_os_error(unsafe { WSAGetLastError() }))
            }
        }

        fn flag(self, level: i32, number: i32, on: bool) -> io::Result<()> {
            self.value(level, number, i32::from(on))
        }

        fn number(self, level: i32, option: i32, value: u32) -> io::Result<()> {
            self.value(level, option, number(value)?)
        }

        /// In milliseconds. Zero is no limit for the system, so the caller cannot mean it; that is `Duration::MAX`.
        fn limit(self, number: i32, time: Duration) -> io::Result<()> {
            match time {
                Duration::ZERO => invalid(),
                Duration::MAX => self.value(SOL_SOCKET, number, 0),
                time => self.value(SOL_SOCKET, number, units(time, MILLISECOND)),
            }
        }

        fn general(self, option: &GeneralOption) -> io::Result<()> {
            match option {
                GeneralOption::ReuseAddress(on) => self.flag(SOL_SOCKET, WinSock::SO_REUSEADDR, *on),
                GeneralOption::RecvBufferSize(bytes) => self.number(SOL_SOCKET, WinSock::SO_RCVBUF, *bytes),
                GeneralOption::SendBufferSize(bytes) => self.number(SOL_SOCKET, WinSock::SO_SNDBUF, *bytes),
                GeneralOption::RecvTimeout(time) => self.limit(WinSock::SO_RCVTIMEO, *time),
                GeneralOption::SendTimeout(time) => self.limit(WinSock::SO_SNDTIMEO, *time),
                GeneralOption::Linger(linger) => {
                    let (on, time) = match linger {
                        Linger::Off => (0, Duration::ZERO),
                        Linger::For(time) => (1, *time),
                    };
                    let seconds = u16::try_from(units(time, SECOND)).unwrap_or(u16::MAX);
                    self.value(SOL_SOCKET, WinSock::SO_LINGER, WinSock::LINGER { l_onoff: on, l_linger: seconds })
                }
                GeneralOption::OutOfBandInline(on) => self.flag(SOL_SOCKET, WinSock::SO_OOBINLINE, *on),
                GeneralOption::ReusePort(_)
                | GeneralOption::Priority(_)
                | GeneralOption::Mark(_)
                | GeneralOption::BindDevice(_)
                | GeneralOption::CpuAffinity(_)
                | GeneralOption::BusyPoll(_) => unsupported(),
            }
        }

        fn ip(self, option: &IpOption) -> io::Result<()> {
            match option {
                IpOption::TtlV4(hops) => self.number(IP, WinSock::IP_TTL, *hops),
                IpOption::UnicastHopsV6(hops) => self.number(V6, WinSock::IPV6_UNICAST_HOPS, *hops),
                IpOption::TosV4(tos) => self.number(IP, WinSock::IP_TOS, *tos),
                IpOption::TclassV6(class) => self.number(V6, WinSock::IPV6_TCLASS, *class),
                IpOption::OnlyV6(on) => self.flag(V6, WinSock::IPV6_V6ONLY, *on),
                IpOption::RecvTosV4(on) => self.flag(IP, WinSock::IP_RECVTOS, *on),
                IpOption::RecvTclassV6(on) => self.flag(V6, WinSock::IPV6_RECVTCLASS, *on),
                IpOption::MinTtlV4(_)
                | IpOption::MinHopcountV6(_)
                | IpOption::FreebindV4(_)
                | IpOption::FreebindV6(_)
                | IpOption::TransparentV4(_)
                | IpOption::TransparentV6(_)
                | IpOption::RecvHoplimitV6(_) => unsupported(),
            }
        }

        fn tcp(self, option: &TcpOption) -> io::Result<()> {
            match option {
                TcpOption::Nodelay(on) => self.flag(TCP, WinSock::TCP_NODELAY, *on),
                TcpOption::Keepalive(on) => self.flag(SOL_SOCKET, WinSock::SO_KEEPALIVE, *on),
                TcpOption::KeepaliveTime(time) => self.value(TCP, WinSock::TCP_KEEPIDLE, units(*time, SECOND)),
                TcpOption::KeepaliveInterval(time) => self.value(TCP, WinSock::TCP_KEEPINTVL, units(*time, SECOND)),
                TcpOption::KeepaliveRetries(count) => self.number(TCP, WinSock::TCP_KEEPCNT, *count),
                TcpOption::Cork(_)
                | TcpOption::Quickack(_)
                | TcpOption::UserTimeout(_)
                | TcpOption::Congestion(_)
                | TcpOption::Mss(_)
                | TcpOption::NotsentLowat(_)
                | TcpOption::ThinLinearTimeouts(_)
                | TcpOption::DeferAccept(_) => unsupported(),
            }
        }

        fn udp(self, option: &UdpOption) -> io::Result<()> {
            match option {
                UdpOption::Broadcast(on) => self.flag(SOL_SOCKET, WinSock::SO_BROADCAST, *on),
                UdpOption::JoinV4(group, at) => self.value(IP, WinSock::IP_ADD_MEMBERSHIP, group_v4(*group, *at)?),
                UdpOption::LeaveV4(group, at) => self.value(IP, WinSock::IP_DROP_MEMBERSHIP, group_v4(*group, *at)?),
                UdpOption::JoinSourceV4(group, source, at) => {
                    self.value(IP, WinSock::IP_ADD_SOURCE_MEMBERSHIP, from_source(*group, *source, *at))
                }
                UdpOption::LeaveSourceV4(group, source, at) => {
                    self.value(IP, WinSock::IP_DROP_SOURCE_MEMBERSHIP, from_source(*group, *source, *at))
                }
                UdpOption::JoinV6(group, at) => self.value(V6, WinSock::IPV6_ADD_MEMBERSHIP, group_v6(*group, *at)),
                UdpOption::LeaveV6(group, at) => self.value(V6, WinSock::IPV6_DROP_MEMBERSHIP, group_v6(*group, *at)),
                UdpOption::InterfaceV4(at) => self.value(IP, WinSock::IP_MULTICAST_IF, in_addr(interface(*at)?)),
                UdpOption::InterfaceV6(at) => self.number(V6, WinSock::IPV6_MULTICAST_IF, *at),
                UdpOption::TtlV4(hops) => self.number(IP, WinSock::IP_MULTICAST_TTL, *hops),
                UdpOption::HopsV6(hops) => self.number(V6, WinSock::IPV6_MULTICAST_HOPS, *hops),
                UdpOption::LoopV4(on) => self.flag(IP, WinSock::IP_MULTICAST_LOOP, *on),
                UdpOption::LoopV6(on) => self.flag(V6, WinSock::IPV6_MULTICAST_LOOP, *on),
                UdpOption::Segment(_) | UdpOption::AllV4(_) | UdpOption::AllV6(_) => unsupported(),
            }
        }
    }

    fn in_addr(address: Ipv4Addr) -> IN_ADDR {
        IN_ADDR { S_un: IN_ADDR_0 { S_addr: u32::from_ne_bytes(address.octets()) } }
    }

    fn group_v4(group: Ipv4Addr, at: Interface) -> io::Result<IP_MREQ> {
        Ok(IP_MREQ { imr_multiaddr: in_addr(group), imr_interface: in_addr(interface(at)?) })
    }

    fn from_source(group: Ipv4Addr, source: Ipv4Addr, interface: Ipv4Addr) -> IP_MREQ_SOURCE {
        IP_MREQ_SOURCE { imr_multiaddr: in_addr(group), imr_sourceaddr: in_addr(source), imr_interface: in_addr(interface) }
    }

    fn group_v6(group: Ipv6Addr, interface: u32) -> IPV6_MREQ {
        IPV6_MREQ { ipv6mr_multiaddr: IN6_ADDR { u: IN6_ADDR_0 { Byte: group.octets() } }, ipv6mr_interface: interface }
    }

    /// Windows takes the number of an interface in the place of its address, as `0.x.x.x`.
    fn interface(interface: Interface) -> io::Result<Ipv4Addr> {
        match interface {
            Interface::Any => Ok(Ipv4Addr::UNSPECIFIED),
            Interface::Address(address) => Ok(address),
            Interface::Index(index) if index < 1 << 24 => Ok(Ipv4Addr::from(index)),
            Interface::Index(_) => invalid(),
        }
    }
}
