//! A thread without timers.

#[derive(Debug, Clone)]
pub struct GlobalTimer;

pub mod local {
    use std::marker::PhantomData;

    use crate::sync::Instant;

    #[derive(Debug)]
    pub struct LocalDriver(PhantomData<*const ()>);

    #[derive(Debug)]
    pub struct Suspended(PhantomData<*const ()>);

    pub fn suspend() -> Suspended {
        Suspended(PhantomData)
    }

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
