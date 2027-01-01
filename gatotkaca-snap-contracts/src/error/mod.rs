//! The errors that snap's own code makes.
//!
//! [`SnapError`] has them all. Each is a constant, and so is the [`std::io::Error`] it turns into: none allocates. What the system refuses is
//! not here: that stays the system's error, which does not allocate either.

mod errno;
mod snap_error;

pub use snap_error::SnapError;
