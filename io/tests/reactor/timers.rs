//! What the tests of timers share: a timer as snap's users have one, local or global.

use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll, Waker};

use adaptif_gatotkaca_snap_io::timers::shared::contracts::{Deadline, TimerError};
use adaptif_gatotkaca_snap_io::timers::shared::{Timer, TimerHandle};
use adaptif_gatotkaca_snap_io::timers::{GlobalTimer, local};

#[derive(Clone, Copy, PartialEq, Eq)]
pub enum Scope {
    Local,
    Global,
}

/// The wheel of a timer thread, or one that only the test drives.
#[derive(Clone)]
pub enum Home {
    Thread(Arc<GlobalTimer>),
    Wheel(TimerHandle),
}

pub struct Owned {
    home: Home,
    scope: Scope,
    timer: Pin<Box<Timer<TimerHandle>>>,
}

impl Owned {
    pub fn new(home: &Home, scope: Scope, deadline: impl Into<Deadline>) -> Self {
        let wheel = match home {
            Home::Thread(global) => global.handle(),
            Home::Wheel(wheel) => wheel,
        };
        Self { home: home.clone(), scope, timer: Box::pin(Timer::new(wheel.clone(), deadline)) }
    }

    fn settled(&mut self) -> Pin<&mut Timer<TimerHandle>> {
        if self.scope == Scope::Local {
            match &self.home {
                Home::Thread(global) => global.settle(self.timer.as_mut()),
                Home::Wheel(wheel) => local::settle(self.timer.as_mut(), wheel),
            }
        }
        self.timer.as_mut()
    }

    pub fn poll(&mut self, waker: &Waker) -> Poll<Result<(), TimerError>> {
        self.settled().poll(&mut Context::from_waker(waker))
    }

    pub fn reset(&mut self, deadline: impl Into<Deadline>) {
        self.settled().reset(deadline);
    }

    pub fn disarm(&mut self) {
        self.timer.as_mut().disarm();
    }

    pub fn deadline(&self) -> Deadline {
        self.timer.deadline()
    }

    pub fn is_elapsed(&self) -> bool {
        self.timer.is_elapsed()
    }
}
