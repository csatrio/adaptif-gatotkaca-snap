//! A reactor without signals.

use std::task::Waker;

#[derive(Debug, Default)]
pub(crate) struct SignalHub {
    _none: (),
}

impl SignalHub {
    pub(crate) fn receive(&self, _: &mut Vec<Waker>) {}

    pub(crate) fn drain_into(&self, _: &mut Vec<Waker>) {}
}
