//! The errors of snap's own code, through the public API.

use std::io::{self, ErrorKind};

use adaptif_gatotkaca_snap_contracts::error::SnapError;

#[test]
fn each_has_its_kind_and_none_is_on_the_heap() {
    for (error, kind) in [
        (SnapError::ShutDown, ErrorKind::NotConnected),
        (SnapError::NoThread, ErrorKind::ResourceBusy),
        (SnapError::WouldBlock, ErrorKind::WouldBlock),
        (SnapError::TimedOut, ErrorKind::TimedOut),
        (SnapError::NoTimers, ErrorKind::Unsupported),
        (SnapError::Unsupported, ErrorKind::Unsupported),
        (SnapError::InvalidArgument, ErrorKind::InvalidInput),
        (SnapError::NoAddress, ErrorKind::InvalidInput),
        (SnapError::SocketInUse, ErrorKind::ResourceBusy),
        (SnapError::TooManyListeners, ErrorKind::QuotaExceeded),
        (SnapError::UnexpectedEof, ErrorKind::UnexpectedEof),
        (SnapError::WriteZero, ErrorKind::WriteZero),
    ] {
        let made = io::Error::from(error);
        // Only an error on the heap has something inside: what `io::Error::new` was given.
        assert_eq!((made.kind(), made.get_ref().is_none()), (kind, true), "{error:?}");
    }
    for error in [SnapError::AddressFamily, SnapError::NameTooLong] {
        assert!(io::Error::from(error).get_ref().is_none(), "{error:?}");
    }
}

/// Should std change them, the kind is still right, and only this fails.
#[test]
fn some_are_the_constants_of_std_with_their_text() {
    for (error, text) in [
        (SnapError::NoAddress, "could not resolve to any addresses"),
        (SnapError::UnexpectedEof, "failed to fill whole buffer"),
        (SnapError::WriteZero, "failed to write whole buffer"),
    ] {
        assert_eq!(io::Error::from(error).to_string(), text);
    }
}
