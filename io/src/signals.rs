//! Process signals.
//!
//! A handler is installed when the first listener asks for a signal, and stays: it cannot be known what to put back. It replaces a handler
//! that was there.
//!
//! On unix a handler may do next to nothing, so ours only writes a byte to a socket that the reactor watches. Each reactor with a listener has
//! such a socket pair, from a fixed table. The pairs are never closed: a handler may be about to write to one. A reactor that goes gives
//! its pair to the next one.

use std::io;
use std::pin::Pin;
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll, Waker};

use adaptif_gatotkaca_runtime::signals::Signal;
use polling::Poller;

use crate::lock;
use crate::reactor::Reactor;
use crate::reactors::Reactors;
use crate::slab::Slab;

/// The key of the reactor's end of the socket pair. Sources count up from zero; `usize::MAX` is the poller's own.
pub(crate) const SIGNAL_KEY: usize = usize::MAX - 1;

const SIGNALS: usize = 3;

fn index(signal: Signal) -> Option<usize> {
    match signal {
        Signal::Interrupt => Some(0),
        Signal::Terminate => Some(1),
        Signal::Hangup => Some(2),
        _ => None,
    }
}

/// The listeners of one reactor.
#[derive(Debug, Default)]
pub(crate) struct SignalHub {
    state: Mutex<Hub>,
}

#[derive(Debug)]
struct Hub {
    /// How often each signal has come.
    counts: [u64; SIGNALS],
    waiting: Slab<Option<Waker>>,
    source: Option<sys::Source>,
}

impl Default for Hub {
    fn default() -> Self {
        Self { counts: [0; SIGNALS], waiting: Slab::new(), source: None }
    }
}

impl SignalHub {
    /// Notes what has come and collects the listeners.
    pub(crate) fn receive(&self, poller: &Poller, wakers: &mut Vec<Waker>) {
        let mut hub = lock(&self.state);
        let hub = &mut *hub;
        if let Some(source) = &hub.source {
            for (count, came) in hub.counts.iter_mut().zip(source.receive(poller)) {
                *count += u64::from(came);
            }
        }
        wakers.extend(hub.waiting.iter_mut().filter_map(Option::take));
    }

    pub(crate) fn drain_into(&self, wakers: &mut Vec<Waker>) {
        wakers.extend(lock(&self.state).waiting.iter_mut().filter_map(Option::take));
    }

    /// Notes one signal, from a thread of the system.
    #[cfg(windows)]
    fn deliver(&self, index: usize) {
        let mut wakers = Vec::new();
        {
            let mut hub = lock(&self.state);
            hub.counts[index] += 1;
            wakers.extend(hub.waiting.iter_mut().filter_map(Option::take));
        }
        wakers.into_iter().for_each(Waker::wake);
    }
}

/// Tells of the deliveries of one signal since it was made. Those between two looks may count as one.
#[derive(Debug)]
pub struct SignalListener {
    reactor: Arc<Reactor>,
    index: usize,
    /// The count it has told of.
    seen: u64,
    waiting: Option<usize>,
}

impl SignalListener {
    /// Listens for `signal`, and installs its handler if this is the first time.
    ///
    /// # Errors
    ///
    /// `Unsupported` for a signal the system lacks, or the system's error.
    pub fn new(reactors: &Reactors, signal: Signal) -> io::Result<Self> {
        // The signals of a runtime are heard in its first reactor.
        let reactor = reactors.first();
        let index = index(signal).ok_or(io::ErrorKind::Unsupported)?;
        let seen = {
            let mut hub = lock(&reactor.signals.state);
            if hub.source.is_none() {
                hub.source = Some(sys::Source::new(reactor)?);
            }
            hub.counts[index]
        };
        sys::install(index)?;
        Ok(Self { reactor: reactor.clone(), index, seen, waiting: None })
    }

    /// Ready with `true` when the signal has come, or with `false` when the reactor was stopped.
    pub fn poll_recv(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<bool> {
        let this = self.get_mut();
        let mut hub = lock(&this.reactor.signals.state);
        let count = hub.counts[this.index];
        if count != this.seen {
            this.seen = count;
            return Poll::Ready(true);
        }
        // Under the lock: the wakers are taken after the flag was set.
        if this.reactor.is_stopped() {
            return Poll::Ready(false);
        }
        let key = *this.waiting.get_or_insert_with(|| hub.waiting.insert_with(|_| None));
        let old = hub.waiting.get_mut(key).and_then(|waker| waker.replace(cx.waker().clone()));
        drop(hub);
        drop(old);
        Poll::Pending
    }
}

impl Drop for SignalListener {
    fn drop(&mut self) {
        if let Some(key) = self.waiting {
            let waker = lock(&self.reactor.signals.state).waiting.remove(key);
            drop(waker);
        }
    }
}

#[cfg(unix)]
mod sys {
    use std::ffi::{c_int, c_void};
    use std::io::{self, Read};
    use std::os::fd::AsRawFd;
    use std::os::unix::net::UnixStream;
    use std::sync::atomic::{AtomicBool, AtomicI32, Ordering};
    use std::sync::{Arc, Mutex, OnceLock};

    use polling::{Event, Poller};

    use super::{SIGNAL_KEY, SIGNALS};
    use crate::lock;
    use crate::reactor::Reactor;

    /// Reactors with a signal listener at one time.
    const SLOTS: usize = 64;
    /// SIGINT, SIGTERM and SIGHUP: the same numbers on every unix.
    const NUMBERS: [c_int; SIGNALS] = [2, 15, 1];

    /// What the handler reads. Only atomics, so that it is safe in a signal handler.
    struct Slot {
        /// The end to write to, once the slot was used; it stays open for good.
        writer: AtomicI32,
        /// Whether a reactor listens here.
        used: AtomicBool,
        /// A byte for this signal is on its way: no other is needed, and the socket can never be full.
        pending: [AtomicBool; SIGNALS],
    }

    static TABLE: [Slot; SLOTS] =
        [const { Slot { writer: AtomicI32::new(-1), used: AtomicBool::new(false), pending: [const { AtomicBool::new(false) }; SIGNALS] } };
            SLOTS];

    /// The pairs, by slot. Never closed.
    static PAIRS: [OnceLock<(UnixStream, UnixStream)>; SLOTS] = [const { OnceLock::new() }; SLOTS];

    unsafe extern "C" {
        fn signal(number: c_int, handler: usize) -> usize;
        fn write(fd: c_int, bytes: *const c_void, count: usize) -> isize;
    }

    /// Runs in the middle of any code: only atomics and `write`, which is async-signal-safe. The write cannot fail, so `errno` stays as it is.
    extern "C" fn on_signal(number: c_int) {
        let Some(index) = NUMBERS.iter().position(|known| *known == number) else { return };
        for slot in &TABLE {
            let writer = slot.writer.load(Ordering::Acquire);
            if writer >= 0 && slot.used.load(Ordering::Acquire) && !slot.pending[index].swap(true, Ordering::AcqRel) {
                let byte = index as u8;
                // SAFETY: the descriptor is never closed, and the pointer is to one live byte.
                unsafe { write(writer, (&raw const byte).cast(), 1) };
            }
        }
    }

    pub(super) fn install(index: usize) -> io::Result<()> {
        static INSTALLED: Mutex<[bool; SIGNALS]> = Mutex::new([false; SIGNALS]);
        let mut installed = lock(&INSTALLED);
        if !installed[index] {
            let handler: extern "C" fn(c_int) = on_signal;
            // SAFETY: a valid signal number, and a handler that does only what a handler may.
            if unsafe { signal(NUMBERS[index], handler as usize) } == usize::MAX {
                return Err(io::Error::last_os_error());
            }
            installed[index] = true;
        }
        Ok(())
    }

    /// A slot of the table, in the poller of one reactor.
    #[derive(Debug)]
    pub(super) struct Source {
        slot: usize,
        reader: &'static UnixStream,
    }

    impl Source {
        pub(super) fn new(reactor: &Arc<Reactor>) -> io::Result<Self> {
            let free = |slot: &Slot| slot.used.compare_exchange(false, true, Ordering::AcqRel, Ordering::Acquire).is_ok();
            let slot = TABLE.iter().position(free).ok_or_else(|| io::Error::other("too many runtimes listen for signals"))?;
            // From here on dropping it frees the slot.
            let (reader, writer) = match PAIRS[slot].get() {
                Some(pair) => pair,
                None => {
                    let pair = UnixStream::pair().and_then(|(reader, writer)| {
                        reader.set_nonblocking(true)?;
                        writer.set_nonblocking(true)?;
                        Ok((reader, writer))
                    });
                    match pair {
                        Ok(pair) => PAIRS[slot].get_or_init(|| pair),
                        Err(error) => {
                            TABLE[slot].used.store(false, Ordering::Release);
                            return Err(error);
                        }
                    }
                }
            };
            let this = Self { slot, reader };
            // What came for the reactor that had the slot before.
            this.take();
            TABLE[slot].writer.store(writer.as_raw_fd(), Ordering::Release);
            // SAFETY: the socket is never closed. It is taken out of this poller when the poller goes, or in `Drop` below by the system: a poller
            // forgets its sources when it is closed.
            unsafe { reactor.poller.add(reader, Event::readable(SIGNAL_KEY)) }?;
            Ok(this)
        }

        /// Reads what has come. The flag is cleared after its byte is read: a signal that comes later sends a new byte.
        fn take(&self) -> [bool; SIGNALS] {
            let mut came = [false; SIGNALS];
            let mut bytes = [0; 16];
            while let Ok(count @ 1..) = (&mut &*self.reader).read(&mut bytes) {
                for byte in &bytes[..count] {
                    let index = usize::from(*byte);
                    TABLE[self.slot].pending[index].store(false, Ordering::Release);
                    came[index] = true;
                }
            }
            came
        }

        pub(super) fn receive(&self, poller: &Poller) -> [bool; SIGNALS] {
            let came = self.take();
            let _ = poller.modify(self.reader, Event::readable(SIGNAL_KEY));
            came
        }
    }

    impl Drop for Source {
        fn drop(&mut self) {
            TABLE[self.slot].used.store(false, Ordering::Release);
        }
    }
}

#[cfg(windows)]
mod sys {
    use std::io;
    use std::sync::{Arc, Mutex, Weak};

    use polling::Poller;
    use windows_sys::Win32::System::Console::{CTRL_C_EVENT, CTRL_CLOSE_EVENT, SetConsoleCtrlHandler};
    use windows_sys::core::BOOL;

    use super::SIGNALS;
    use crate::lock;
    use crate::reactor::Reactor;

    /// The reactors with a listener.
    static LISTENING: Mutex<Vec<Weak<Reactor>>> = Mutex::new(Vec::new());
    static INSTALLED: Mutex<[bool; SIGNALS]> = Mutex::new([false; SIGNALS]);

    /// Called on a thread of the system's own, so it may take locks.
    unsafe extern "system" fn on_event(event: u32) -> BOOL {
        let index = match event {
            CTRL_C_EVENT => 0,
            CTRL_CLOSE_EVENT => 1,
            _ => return 0,
        };
        if !lock(&INSTALLED)[index] {
            return 0;
        }
        let reactors: Vec<_> = lock(&LISTENING).iter().filter_map(Weak::upgrade).collect();
        reactors.iter().for_each(|reactor| reactor.signals.deliver(index));
        if event == CTRL_CLOSE_EVENT {
            // The process ends as soon as this returns: leave the time the system gives to whoever listens.
            loop {
                std::thread::park();
            }
        }
        1
    }

    pub(super) fn install(index: usize) -> io::Result<()> {
        if index == 2 {
            return Err(io::Error::new(io::ErrorKind::Unsupported, "SIGHUP is unix only"));
        }
        let mut installed = lock(&INSTALLED);
        if !installed.contains(&true) {
            // SAFETY: the handler has the signature the call asks for, and lives as long as the process.
            if unsafe { SetConsoleCtrlHandler(Some(on_event), 1) } == 0 {
                return Err(io::Error::last_os_error());
            }
        }
        installed[index] = true;
        Ok(())
    }

    #[derive(Debug)]
    pub(super) struct Source;

    impl Source {
        pub(super) fn new(reactor: &Arc<Reactor>) -> io::Result<Self> {
            let mut listening = lock(&LISTENING);
            listening.retain(|reactor| reactor.strong_count() > 0);
            listening.push(Arc::downgrade(reactor));
            Ok(Self)
        }

        pub(super) fn receive(&self, _: &Poller) -> [bool; SIGNALS] {
            [false; SIGNALS]
        }
    }
}
