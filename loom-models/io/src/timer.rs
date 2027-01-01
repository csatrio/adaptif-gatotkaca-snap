//! A thread without timers.

#[derive(Debug)]
pub struct GlobalTimer;

pub mod local {
    use std::marker::PhantomData;

    use crate::sync::Instant;

    #[derive(Debug)]
    pub struct LocalDriver(PhantomData<*const ()>);

    pub fn enter() -> LocalDriver {
        LocalDriver(PhantomData)
    }

    pub fn next_wake() -> Option<Instant> {
        None
    }

    pub fn process() -> bool {
        false
    }
}
