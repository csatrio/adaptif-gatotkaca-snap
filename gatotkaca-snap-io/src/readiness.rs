//! The runtime interface's readiness, on top of a source.
//!
//! A source tells of events; the interface asks for a state: ready until the caller clears it. That is one flag per direction here. Clearing
//! loses nothing: the next wait asks the poller again, and in one-shot mode a poller answers with the state of the moment.

use std::io;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use adaptif_gatotkaca_runtime::readiness::{GatotkacaReadiness, GatotkacaRegistration, RawSource};

use crate::reactor::{Reactor, Stopped};
use crate::source::{READ, Ready, Source, WRITE};

/// Registers descriptors and sockets of the caller with a reactor.
#[derive(Debug, Clone)]
pub struct Readiness(Arc<Reactor>);

impl Readiness {
    /// Readiness from `reactor`.
    pub fn new(reactor: Arc<Reactor>) -> Self {
        Self(reactor)
    }
}

impl GatotkacaReadiness for Readiness {
    type Registration = Registration;

    unsafe fn register(&self, source: RawSource) -> io::Result<Registration> {
        if self.0.refuses_registrations() {
            return Err(Stopped.into());
        }
        // SAFETY: the caller keeps the object open, and the same, until the registration is dropped, which takes the source out.
        let source = self.0.insert_io(|key| unsafe { Source::new(source, key) })?;
        Ok(Registration { reactor: self.0.clone(), source, ready: [AtomicBool::new(false), AtomicBool::new(false)] })
    }
}

/// One object of the caller's in the reactor. Dropping it takes the object out and leaves it open.
#[derive(Debug)]
pub struct Registration {
    reactor: Arc<Reactor>,
    source: Arc<Source>,
    /// By direction: found ready, and not cleared since.
    ready: [AtomicBool; 2],
}

impl Registration {
    async fn wait(&self, direction: usize) -> io::Result<()> {
        if !self.ready[direction].load(Ordering::Acquire) {
            Ready::new(self.reactor.clone(), self.source.clone(), direction).await?;
            self.ready[direction].store(true, Ordering::Release);
        }
        Ok(())
    }
}

impl GatotkacaRegistration for Registration {
    fn readable(&self) -> impl Future<Output = io::Result<()>> + Send {
        self.wait(READ)
    }

    fn writable(&self) -> impl Future<Output = io::Result<()>> + Send {
        self.wait(WRITE)
    }

    fn clear_readable(&self) {
        self.ready[READ].store(false, Ordering::Release);
    }

    fn clear_writable(&self) {
        self.ready[WRITE].store(false, Ordering::Release);
    }
}

impl Drop for Registration {
    fn drop(&mut self) {
        self.reactor.remove_io(&self.source);
    }
}
