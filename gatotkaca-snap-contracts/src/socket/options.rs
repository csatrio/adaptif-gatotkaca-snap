//! The list, and what it is to be refused.

use std::error::Error;
use std::ffi::c_int;
use std::fmt;
use std::io;

use super::{GeneralOption, IpOption, TcpOption, UdpOption, UnixOption};

/// Options for sockets: see the [module](super). Each method adds one, and they are set in the order they were named.
///
/// What is not named stays as the system has it. If one is named twice, both are set, so the later one holds.
///
/// A value that cannot be right, such as a number beyond `i32::MAX` or a name that is too long, is refused with the kind `InvalidInput`, when it
/// is set. Whether the system takes any other is for the system to say. A time is rounded up to the unit of its option, and one that is too
/// long is the longest there is.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
#[must_use = "it does nothing until it is given to a socket"]
pub struct SocketOptions {
    list: Vec<SocketOption>,
}

/// One option with its value, by the kind of socket that has it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum SocketOption {
    /// Every socket.
    General(GeneralOption),
    /// IPv4 and IPv6.
    Ip(IpOption),
    /// TCP.
    Tcp(TcpOption),
    /// UDP.
    Udp(UdpOption),
    /// Unix sockets.
    Unix(UnixOption),
    /// Any that has no name here: see [`SocketOptions::other`].
    Other {
        /// The level, as for `setsockopt(2)`.
        level: c_int,
        /// The option of that level.
        number: c_int,
        /// Its value.
        value: c_int,
    },
}

impl SocketOption {
    /// Its name in C, such as `TCP_NODELAY`.
    pub fn name(&self) -> &'static str {
        match self {
            Self::General(option) => option.name(),
            Self::Ip(option) => option.name(),
            Self::Tcp(option) => option.name(),
            Self::Udp(option) => option.name(),
            Self::Unix(option) => option.name(),
            Self::Other { .. } => "other",
        }
    }
}

impl SocketOptions {
    /// No option.
    pub const fn new() -> Self {
        Self { list: Vec::new() }
    }

    /// Whether it changes nothing.
    pub const fn is_empty(&self) -> bool {
        self.list.is_empty()
    }

    /// The options, in the order they are to be set. Whoever sets them ends at the first that is refused, and says which it was ([`Refused`]).
    pub fn list(&self) -> &[SocketOption] {
        &self.list
    }

    /// An option that has no method here and whose value is an `int`: `level` and `number` as for `setsockopt(2)`, of the system at hand.
    pub fn other(self, level: c_int, number: c_int, value: c_int) -> Self {
        self.with(SocketOption::Other { level, number, value })
    }

    pub(super) fn with(mut self, option: SocketOption) -> Self {
        self.list.push(option);
        self
    }
}

/// An option was not set. It turns into the [`io::Error`] of the system, which does not say which option it was.
#[derive(Debug)]
pub struct Refused {
    option: &'static str,
    error: io::Error,
}

impl Refused {
    /// That `option` was refused, because of `error`.
    pub fn new(option: &SocketOption, error: io::Error) -> Self {
        Self { option: option.name(), error }
    }

    /// The name of the option in C, such as `TCP_NODELAY`.
    pub fn option(&self) -> &'static str {
        self.option
    }
}

impl fmt::Display for Refused {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "the option {} was refused: {}", self.option, self.error)
    }
}

impl Error for Refused {
    fn source(&self) -> Option<&(dyn Error + 'static)> {
        Some(&self.error)
    }
}

impl From<Refused> for io::Error {
    fn from(refused: Refused) -> Self {
        refused.error
    }
}

/// An enum of options, and the methods of [`SocketOptions`] that add them: each with its name in C, its variant, and what that holds.
macro_rules! options {
    (
        $(#[$about:meta])*
        $kind:ident in $of:ident {$(
            $(#[$note:meta])*
            $method:ident($($argument:ident: $ty:ty),+) => $name:ident, $variant:ident($($field:ty = $value:expr),+);
        )*}
    ) => {
        $(#[$about])*
        #[derive(Clone, Debug, PartialEq, Eq)]
        pub enum $kind {$(
            #[doc = concat!("`", stringify!($name), "`, of [`", stringify!($method), "`](super::SocketOptions::", stringify!($method), ").")]
            $variant($($field),+),
        )*}

        impl $kind {
            /// Its name in C.
            pub fn name(&self) -> &'static str {
                match self {
                    $(Self::$variant(..) => stringify!($name),)*
                }
            }
        }

        impl super::SocketOptions {$(
            $(#[$note])*
            #[doc = concat!("\n\nThe option `", stringify!($name), "`.")]
            pub fn $method(self, $($argument: $ty),+) -> Self {
                self.with(super::SocketOption::$of($kind::$variant($($value),+)))
            }
        )*}
    };
}
pub(super) use options;
