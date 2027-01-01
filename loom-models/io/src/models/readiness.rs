//! The readiness of the runtime interface: a flag for each direction, on top of a source.

use std::future::Future;
use std::pin::pin;
use std::sync::Arc;
use std::task::{Context, Waker};

use adaptif_gatotkaca_runtime::readiness::{GatotkacaReadiness, GatotkacaRegistration};
use loom::thread;

use super::rig::{Rig, check};
use crate::readiness::{Readiness, Registration};

/// Another object than the rig's own.
const OBJECT: i32 = 4;

fn register(rig: &Rig) -> Arc<Registration> {
    // SAFETY: the poller of the models touches no object.
    Arc::new(unsafe { Readiness::new(rig.reactor.clone()).register(OBJECT) }.unwrap())
}

/// Clearing the flag while another task asks for it loses nothing: the object is readable all the time, and whoever asks next is told so
/// after a round or two.
#[test]
fn clear_races_wait() {
    check(None, || {
        let rig = Rig::new();
        let registration = register(&rig);
        rig.os.set(OBJECT, true, false);
        let waker = Waker::from(rig.awaiter.clone());
        {
            let mut first = pin!(registration.readable());
            assert!(rig.until_ready(|| first.as_mut().poll(&mut Context::from_waker(&waker))).is_ok());
        }
        let clears = thread::spawn({
            let registration = registration.clone();
            move || registration.clear_readable()
        });
        let waits = thread::spawn({
            let (rig, registration) = (rig.clone(), registration.clone());
            move || {
                let waker = Waker::from(rig.awaiter.clone());
                let mut wait = pin!(registration.readable());
                // Ready at once, or it begins to wait and is dropped.
                let _ = wait.as_mut().poll(&mut Context::from_waker(&waker));
            }
        });
        clears.join().unwrap();
        waits.join().unwrap();
        {
            let mut next = pin!(registration.readable());
            assert!(rig.until_ready(|| next.as_mut().poll(&mut Context::from_waker(&waker))).is_ok());
        }
        drop(waker);
        drop(registration);
        rig.end();
    });
}

/// A registration that goes while a round has its event: the source leaves the poller, and no lock waits for the other.
#[test]
fn drop_of_a_registration_races_dispatch() {
    check(None, || {
        let rig = Rig::new();
        let registration = register(&rig);
        let drops = thread::spawn(move || drop(registration));
        let comes = thread::spawn({
            let rig = rig.clone();
            move || {
                rig.os.set(OBJECT, true, false);
                rig.react();
            }
        });
        drops.join().unwrap();
        comes.join().unwrap();
        assert_eq!(rig.os.watched(), 1, "the rig's own source alone");
        rig.end();
    });
}

/// A registration that is made while the reactor begins to refuse them: it fails, or it is one that works.
#[test]
fn register_races_refusal() {
    check(None, || {
        let rig = Rig::new();
        let registers = thread::spawn({
            let rig = rig.clone();
            // SAFETY: the poller of the models touches no object.
            move || unsafe { Readiness::new(rig.reactor.clone()).register(OBJECT) }.ok()
        });
        let refuses = thread::spawn({
            let rig = rig.clone();
            move || rig.reactor.refuse_registrations()
        });
        let registration = registers.join().unwrap();
        refuses.join().unwrap();
        assert_eq!(rig.os.watched(), 1 + usize::from(registration.is_some()));
        drop(registration);
        rig.end();
    });
}
