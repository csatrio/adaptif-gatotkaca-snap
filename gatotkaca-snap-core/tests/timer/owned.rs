//! What the tests of timers share: a timer as snap's users have one, local or global.

use std::future::Future;
use std::pin::Pin;
use std::task::{Context, Poll, Waker};

use gatotkaca_snap_core::timer::shared::contracts::{Deadline, TimerError, Timers};
use gatotkaca_snap_core::timer::shared::{Timer, TimerHandle};
use gatotkaca_snap_core::timer::{GlobalTimer, TimerScope};

pub struct Owned {
    global: GlobalTimer,
    scope: TimerScope,
    timer: Pin<Box<Timer<TimerHandle>>>,
}

impl Owned {
    pub fn new(global: &GlobalTimer, scope: TimerScope, deadline: impl Into<Deadline>) -> Self {
        Self { global: global.clone(), scope, timer: Box::pin(global.timer(deadline.into())) }
    }

    fn settled(&mut self) -> Pin<&mut Timer<TimerHandle>> {
        if self.scope == TimerScope::Local {
            self.global.settle(self.timer.as_mut());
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
