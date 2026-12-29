//! Whose calls a socket has by their names: a mark on its type, and nothing at run time.

mod sealed {
    pub trait Sealed {}
}

/// Whose calls a socket has by their names, where the standard library and the runtime interface have the same names for different ones.
pub trait Shape: sealed::Sealed + 'static {}

/// Those of the standard library.
#[derive(Debug)]
pub enum AsStd {}

/// Those of the runtime interface, by its traits.
#[derive(Debug)]
pub enum AsInterface {}

impl sealed::Sealed for AsStd {}
impl sealed::Sealed for AsInterface {}
impl Shape for AsStd {}
impl Shape for AsInterface {}
