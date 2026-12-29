#!/usr/bin/env python3
"""tokio's own tests, turned into a crate that runs them on the shim.

    python3 -I tokio-shim/scripts/tokio_tests.py <directory>    # writes the crate there

They are taken from the sources of tokio and tokio-test that cargo has unpacked, so that no copy of them is kept here. What is changed:
`#[tokio::test]`, which needs tokio's macros, becomes `#[test]` with a runtime, and the calls in REPLACE. Left out are the tests that use what
the shim lacks on purpose (MISSING), and those in SKIP, each with its reason.
"""
import glob
import os
import pathlib
import re
import sys

SHIM = pathlib.Path(__file__).resolve().parent.parent

FILES = """sync_notify sync_oneshot sync_mpsc sync_semaphore_owned sync_errors time_timeout time_sleep time_interval task_abort
join_handle_panic rt_basic rt_common rt_worker_index task_yield_now udp uds_stream tcp_echo tcp_shutdown duplex_stream io_async_read
io_buf_reader io_buf_writer io_chain io_copy io_copy_buf io_join io_lines io_mem_stream io_read
io_read_buf io_read_exact io_read_int io_read_line io_read_to_end io_read_to_string io_read_until io_repeat io_sink io_split io_take
io_util_empty io_write io_write_all io_write_all_buf io_write_buf io_write_int""".split()

# What gatotkaca-web does not need, and the shim therefore does not have. A test that uses one of these is left out.
MISSING = [
    r"(select|join)!|yield_defers_until_park_inner|(?<!std::)sync::Barrier|sync::watch|LocalSet|start_paused|time::pause|[^_]advance\(ms|stream_with_interval",
    r"\.(try_)?reserve(_many)?\(|\.try_reserve_owned\(|\.(recv|poll_recv)_many\(|\.(blocking_\w+|send_timeout|max_capacity|downgrade)\(",
    r"rx\.(is_closed|is_empty|len|is_terminated)\(|\.(merge|split)\(|\.notified_owned\(",
    r"handle(\(\))?\s*\.block_on\(|\.(peek|poll_peek|try_peek)\w*\(|tokio::fs|TrackPolls|\.on_thread_\w+\(|\.name\(|zero_linger",
]
# The same, where another type of the shim has a method of that name.
MISSING_IN = {
    "udp": r"\.(poll_(recv|send)(_from|_to)?|try_(recv|send)\w*|readable|broadcast)\(",
    # `into_std`: only TCP streams have it, since gatotkaca-web does not need it of a Unix stream. The one test that uses it is Linux's.
    "uds_stream": r"\.(try_\w+|readable|writable|poll_(read|write)_ready|into_std)\(|create_pair",
}
# Tests by name, for any other reason.
SKIP = {
    "sync_mpsc": {"test_is_empty_32_msgs": "uses `is_empty` and `len` of the receiver"},
    "rt_basic": {
        "timeout_panics_when_no_time_handle": "a snap runtime always has timers",
        "panicking_deferred_waker_does_not_abort_or_drop_other_wakes": "about how tokio puts off the wake-up of `yield_now`",
    },
    "rt_common": {
        "nested_rt": "snap lets a thread that is no worker block on a second runtime (PARITY.md, B2)",
        "panic_in_task": "wants the future dropped while the panic unwinds; snap drops it after it caught the panic, as async-task",
    },
    "join_handle_panic": dict.fromkeys(
        ["join_waker_panics_on_drop_after_completion", "join_waker_panics_on_wake_then_drop"],
        "want the waker dropped, and its panic, with the handle; snap drops it, and contains the panic, when it has woken it",
    ),
    "uds_stream": {
        "epollhup": "wants an error of connect when the listener closes meanwhile; on Linux it succeeds and the first use fails, as async-net's "
        "(PARITY.md, N9)"
    },
    "task_abort": {"test_abort_task_that_panics_on_drop_returned": "snap reports the task as cancelled, not as panicked (PARITY.md, K11)"},
}
# Helpers of tests that are left out, which do not compile either; and the socket options at the end of `udp.rs`.
HELPERS = r"""^( *)(async )?fn (yield_defers_until_park_inner|create_pair|read_until_pending|write_until_pending)\b.*?^\1}$|^(///[^\n]*\n)*macro_rules! test .*"""

# Items for which the shim has a longer way: it has only what gatotkaca-web needs.
REPLACE = [
    (r"\.enable_(time|io)\(\)", ".enable_all()"),
    # A runtime that is not leaked: seen by a task that goes with it instead of by a hook.
    (
        r"\.on_thread_start\(move \|\| {\s*let _ = &m;\s*}\)\s*\.build\(\)\s*\.unwrap\(\);",
        ".build().unwrap(); rt.spawn(async move { std::future::pending::<()>().await; drop(m) });",
    ),
    (r"\bUdpSocket::bind\(([^;?]*?)\)\s*\.await", r"crate::snap_support::bind_udp(\1)"),
    (r"\bTcpListener::bind\(([^;?]*?)\)\s*\.await", r"crate::snap_support::bind_tcp(\1)"),
    (r"\bUnixListener::bind\(([^;?]*?)\)(?=\?|\.unwrap)", r"crate::snap_support::bind_unix(\1)"),
    (r"\bUnixStream::connect\(([^;?]*?)\)(?=[;.,)])", r"crate::snap_support::connect_unix(\1)"),
]
SUPPORT = """
#[allow(dead_code)]
mod snap_support {
    use std::io;
    pub fn block_on<F: std::future::Future>(threads: Option<usize>, future: F) -> F::Output {
        let mut builder = match threads {
            None => tokio::runtime::Builder::new_current_thread(),
            Some(threads) => { let mut b = tokio::runtime::Builder::new_multi_thread(); b.worker_threads(threads); b }
        };
        builder.enable_all().build().unwrap().block_on(future)
    }
    pub fn bind_udp(addr: impl std::net::ToSocketAddrs) -> io::Result<tokio::net::UdpSocket> {
        tokio::net::UdpSocket::from_std(std::net::UdpSocket::bind(addr)?)
    }
    pub fn bind_tcp(addr: impl std::net::ToSocketAddrs) -> io::Result<tokio::net::TcpListener> {
        let addr = addr.to_socket_addrs()?.next().unwrap();
        let socket = if addr.is_ipv4() { tokio::net::TcpSocket::new_v4()? } else { tokio::net::TcpSocket::new_v6()? };
        socket.set_reuseaddr(cfg!(unix))?;
        socket.bind(addr)?;
        socket.listen(1024)
    }
    #[cfg(unix)]
    pub fn bind_unix(path: impl AsRef<std::path::Path>) -> io::Result<tokio::net::UnixListener> {
        tokio::net::UnixListener::bind_addr(&std::os::unix::net::SocketAddr::from_pathname(path)?.into())
    }
    #[cfg(unix)]
    pub async fn connect_unix(path: impl AsRef<std::path::Path>) -> io::Result<tokio::net::UnixStream> {
        tokio::net::UnixStream::connect_addr(&std::os::unix::net::SocketAddr::from_pathname(path)?.into()).await
    }
}
"""
# tokio-test takes its streams from tokio-stream, which would bring the real tokio along.
STREAM = """
pub use futures::{Stream, StreamExt};
pub mod wrappers {
    use std::{pin::Pin, task::{Context, Poll}};
    pub struct UnboundedReceiverStream<T>(tokio::sync::mpsc::UnboundedReceiver<T>);
    impl<T> UnboundedReceiverStream<T> { pub fn new(inner: tokio::sync::mpsc::UnboundedReceiver<T>) -> Self { Self(inner) } }
    impl<T> futures::Stream for UnboundedReceiverStream<T> {
        type Item = T;
        fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<T>> { self.0.poll_recv(cx) }
    }
}
"""


def source(name):
    for path in glob.glob(os.path.expanduser(f"~/.cargo/registry/src/*/{name}")):
        return pathlib.Path(path)
    sys.exit(f"FAIL  no sources of {name}: cargo has not fetched them")


ATTRIBUTE = re.compile(r"^(\s*)#\[(?:(test)|(?:tokio::test|maybe_tokio_test)(?:\((.*)\))?)\]\s*$")


def without_inner_attributes(text):
    """`text` without its `#![..]`, which stand on one or on several lines and may have a comment behind them."""
    while found := re.search(r"^#!\[", text, flags=re.M):
        end, depth = found.end(), 1
        while depth:
            depth += {"[": 1, "]": -1}.get(text[end], 0)
            end += 1
        text = text[: found.start()] + text[text.index("\n", end) :]
    return text


def convert(name, text):
    """`text` without the skipped tests, and with a plain `#[test]` on the others."""
    skip = dict(SKIP.get(name, {}))
    lines, out, at, ran, left = text.splitlines(), [], 0, 0, 0
    while at < len(lines):
        attribute = ATTRIBUTE.match(lines[at])
        if not attribute:
            out.append(lines[at])
            at += 1
            continue
        indent, plain, options = attribute.groups()
        end = next(i for i in range(at, len(lines)) if lines[i].rstrip() == indent + "}")
        body = lines[at + 1 : end + 1]
        head = next(i for i, line in enumerate(body) if re.match(r"\s*(async )?fn ", line))
        test = re.search(r"fn ([$\w]+)", body[head]).group(1)
        at = end + 1
        whole = "\n".join(lines[at - len(body) - 1 : at])
        if skip.pop(test, None) or any(re.search(missing, whole) for missing in [*MISSING, MISSING_IN.get(name, "$.")]):
            left += 1
            while out and out[-1].startswith((indent + "#[", indent + "//")):
                out.pop()
            continue
        ran += 1
        if not plain:
            open_at = next(i for i in range(head, len(body)) if body[i].rstrip().endswith("{"))
            threads = "None"
            if "multi_thread" in (options or ""):
                count = re.search(r"worker_threads = (\d+)", options)
                threads = f"Some({count.group(1) if count else 4})"
            body[head] = body[head].replace("async fn", "fn", 1)
            body[open_at] += f" crate::snap_support::block_on({threads}, async move {{"
            body[-1] = indent + "}) }"
        out += [indent + "#[test]"] + body
    if skip:
        sys.exit(f"FAIL  {name}: SKIP names tests that are not there: {' '.join(skip)}")
    text = re.sub(HELPERS, "", "\n".join(out), flags=re.M | re.S)
    text = re.sub(r"^use tokio::test as maybe_tokio_test;$", "", text, flags=re.M)
    # Assertions about types that the shim does not have.
    text = re.sub(r"^impl<.*> Assert\w+ for mpsc::(Permit|PermitIterator|WeakSender|WeakUnboundedSender)<.*\{\}$", "", text, flags=re.M)
    for pattern, by in REPLACE:
        text = re.sub(pattern, by, text)
    return text, ran, left


def main(directory):
    tokio, tokio_test = source("tokio-1.55.1"), source("tokio-test-0.4.6")
    directory.mkdir(parents=True, exist_ok=True)

    def write(path, text):
        path = directory / path
        path.parent.mkdir(parents=True, exist_ok=True)
        # Unchanged files keep their time, so cargo does not build them again.
        if not path.exists() or path.read_text() != text:
            path.write_text(text)

    features = 'features = ["io-util", "net", "rt-multi-thread", "sync", "time"]'
    package = 'version = "0.0.0"\nedition = "2021"\npublish = false\n'
    write(
        "Cargo.toml",
        f'[workspace]\nmembers = ["tokio-test", "tokio-stream"]\n[package]\nname = "tokio-tests"\n{package}autotests = false\n'
        # By tokio's names: its tests ask for them.
        '[features]\ndefault = ["full", "io-util", "macros", "net", "rt", "rt-multi-thread", "sync", "time"]\n'
        'full = []\nio-util = []\nmacros = []\nnet = []\nrt = []\nrt-multi-thread = []\nsync = []\ntime = []\n[dev-dependencies]\n'
        f'tokio = {{ path = "{SHIM}", {features} }}\ntokio-test = {{ path = "tokio-test" }}\nbytes = "1"\nfutures = "0.3"\npin-project-lite = "0.2"\ntokio-stream = {{ path = "tokio-stream" }}\ntempfile = "3"\n'
        # The shim names snap by its version, which is that beside it and not the one on crates.io (docs/QA.md, R105).
        f'[patch.crates-io]\nadaptif-gatotkaca-snap = {{ path = "{SHIM.parent}" }}\nadaptif-gatotkaca-snap-io = {{ path = "{SHIM.parent}/io" }}\n'
        '[[test]]\nname = "tokio_tests"\npath = "tests/all.rs"\n[profile.dev]\ndebug = "line-tables-only"\n',
    )
    write("src/lib.rs", "")
    write(
        "tokio-stream/Cargo.toml",
        f'[package]\nname = "tokio-stream"\n{package}[dependencies]\ntokio = {{ path = "{SHIM}", features = ["sync"] }}\nfutures = "0.3"\n',
    )
    write("tokio-stream/src/lib.rs", STREAM)
    write(
        "tokio-test/Cargo.toml",
        f'[package]\nname = "tokio-test"\n{package}[dependencies]\ntokio = {{ path = "{SHIM}", {features} }}\n'
        'tokio-stream = { path = "../tokio-stream" }\nfutures-core = "0.3"\n',
    )
    for path in (tokio_test / "src").glob("*.rs"):
        write(f"tokio-test/src/{path.name}", path.read_text())

    total, skipped, modules = 0, 0, []
    for name in FILES:
        text, ran, left = convert(name, (tokio / "tests" / f"{name}.rs").read_text())
        total, skipped = total + ran, skipped + left
        # A crate of its own became a module.
        text = without_inner_attributes(text)
        text = re.sub(r"\bcrate::(?!snap_support)", f"crate::{name}::", text)
        write(f"tests/{name}/mod.rs", text)
        modules.append(f"mod {name};")
        for support in (tokio / "tests" / "support").glob("*.rs"):
            write(f"tests/{name}/support/{support.name}", support.read_text())
    write("tests/all.rs", "#![allow(warnings, clippy::all)]\n" + SUPPORT + "\n".join(modules) + "\n")
    print(f"{total} tests of tokio's from {len(FILES)} files; {skipped} left out, for what the shim does not have")


if len(sys.argv) != 2:
    sys.exit(__doc__)
main(pathlib.Path(sys.argv[1]))
