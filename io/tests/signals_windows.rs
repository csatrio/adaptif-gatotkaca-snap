//! Ctrl-C reaches a listener. A process of its own, and one test: the event is for every process of a console.
#![cfg(windows)]
#![allow(clippy::expect_used, reason = "in a test, a missing value is the failure")]

use std::os::windows::process::CommandExt;
use std::pin::Pin;
use std::process::Command;
use std::sync::{Arc, mpsc};
use std::task::{Context, Poll, Wake, Waker};
use std::thread;
use std::time::{Duration, Instant};

use adaptif_gatotkaca_runtime::signals::Signal;
use adaptif_gatotkaca_snap_io::{Reactor, SignalListener};
use windows_sys::Win32::System::Console::{CTRL_C_EVENT, GenerateConsoleCtrlEvent, GetConsoleProcessList, SetConsoleCtrlHandler};

/// Set for the child.
const CHILD: &str = "SNAP_SIGNAL_CHILD";
const CREATE_NEW_CONSOLE: u32 = 0x10;

/// The event would also reach whoever started the tests, a person's shell for example. So the test starts itself again, in a console of its own,
/// and only that child raises it.
#[test]
fn ctrl_c_reaches_a_listener() {
    if std::env::var_os(CHILD).is_some() {
        std::process::exit(i32::from(child() != Some(true)));
    }
    let mut child = Command::new(std::env::current_exe().expect("this executable"))
        .args(["--exact", "ctrl_c_reaches_a_listener", "--nocapture"])
        .env(CHILD, "1")
        .creation_flags(CREATE_NEW_CONSOLE)
        .spawn()
        .expect("the child starts");
    let end = Instant::now() + Duration::from_secs(30);
    let status = loop {
        if let Some(status) = child.try_wait().expect("the child's state") {
            break status;
        }
        if Instant::now() > end {
            child.kill().expect("the child can be ended");
            panic!("the child hangs");
        }
        thread::sleep(Duration::from_millis(10));
    };
    assert!(status.success(), "the child: {status}");
}

struct Woken(mpsc::Sender<()>);

impl Wake for Woken {
    fn wake(self: Arc<Self>) {
        // Nobody waits any more: fine.
        let _ = self.0.send(());
    }
}

/// What the listener said, or nothing within five seconds.
fn child() -> Option<bool> {
    let mut processes = [0; 2];
    // SAFETY: a live array and its length.
    let count = unsafe { GetConsoleProcessList(processes.as_mut_ptr(), 2) };
    assert_eq!(count, 1, "the event must not reach another process");
    // SAFETY: no handler is given. This makes the process take Ctrl-C again: whoever started the tests may have turned it off, and children
    // inherit that.
    assert_ne!(unsafe { SetConsoleCtrlHandler(None, 0) }, 0);

    let reactor = Reactor::new().expect("a poller");
    let run = thread::spawn({
        let reactor = reactor.clone();
        move || reactor.run()
    });
    let mut listener = SignalListener::new(&reactor, Signal::Interrupt).expect("a handler");
    let (sender, woken) = mpsc::channel();
    let waker = Waker::from(Arc::new(Woken(sender)));
    let mut poll = || Pin::new(&mut listener).poll_recv(&mut Context::from_waker(&waker));
    assert!(poll().is_pending(), "nothing has come yet");
    // SAFETY: plain values. Zero: every process of this console, which is this one alone.
    assert_ne!(unsafe { GenerateConsoleCtrlEvent(CTRL_C_EVENT, 0) }, 0);

    let end = Instant::now() + Duration::from_secs(5);
    let came = loop {
        // Asked again after each wake-up: one may come for nothing.
        match woken.recv_timeout(end.saturating_duration_since(Instant::now())) {
            Err(_) => break None,
            Ok(()) => {
                if let Poll::Ready(came) = poll() {
                    break Some(came);
                }
            }
        }
    };
    reactor.stop();
    run.join().expect("the reactor ends");
    came
}
