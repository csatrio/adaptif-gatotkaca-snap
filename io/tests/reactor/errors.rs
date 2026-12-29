//! The errors of the contracts as errors of std's: against the numbers of `libc` and `windows-sys`.

use std::io::{self, ErrorKind};

use adaptif_gatotkaca_snap_contracts::error::SnapError;
#[cfg(unix)]
use libc::{EAFNOSUPPORT, EAGAIN, ENAMETOOLONG};
#[cfg(windows)]
use windows_sys::Win32::Networking::WinSock::{WSAEAFNOSUPPORT as EAFNOSUPPORT, WSAENAMETOOLONG as ENAMETOOLONG, WSAEWOULDBLOCK as EAGAIN};

#[test]
fn the_numbers_are_those_of_the_system() {
    for (error, number) in
        [(SnapError::WouldBlock, EAGAIN), (SnapError::AddressFamily, EAFNOSUPPORT), (SnapError::NameTooLong, ENAMETOOLONG)]
    {
        assert_eq!(io::Error::from(error).raw_os_error(), Some(number), "{error:?}");
    }
    assert_eq!(io::Error::from(SnapError::WouldBlock).kind(), ErrorKind::WouldBlock);
}
