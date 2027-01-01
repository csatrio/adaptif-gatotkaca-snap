//! A watched object is its number here.

use adaptif_gatotkaca_runtime::readiness::RawSource;

#[derive(Debug)]
pub(crate) struct Watched(pub(crate) RawSource);
