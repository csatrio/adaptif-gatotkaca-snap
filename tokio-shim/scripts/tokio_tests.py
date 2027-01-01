#!/usr/bin/env python3
"""The own tests of tokio and of tokio-util, turned into a crate that runs them on the shim.

    python3 -I tokio-shim/scripts/tokio_tests.py <directory>    # writes the crate there

They are taken from the sources of tokio, tokio-util and tokio-test that cargo has unpacked, so that no copy of them is kept here. What is changed
are the calls in REPLACE. Left out are the tests that use what
the shim lacks on purpose (MISSING), and those in SKIP, each with its reason.
"""
import glob
import os
import pathlib
import re
import sys
import tomllib

SHIM = pathlib.Path(__file__).resolve().parent.parent


def util():
    """The tokio-util that goes with the shim: from where the workspace takes `adaptif-gatotkaca-tokio-shim`, a tag or, for a time, a folder."""
    origin = tomllib.loads((SHIM.parent / "Cargo.toml").read_text())["workspace"]["dependencies"]["adaptif-gatotkaca-tokio-shim"]
    if "path" in origin:
        origin = {"path": (SHIM.parent / origin["path"]).resolve().parent / "tokio-util"}
    return ", ".join(f'{key} = "{value}"' for key, value in origin.items())


FILES = """sync_notify sync_oneshot sync_mpsc sync_semaphore_owned sync_errors time_timeout time_sleep time_interval task_abort
join_handle_panic rt_basic rt_common rt_worker_index task_yield_now udp uds_stream tcp_echo tcp_shutdown duplex_stream io_async_read
io_buf_reader io_buf_writer io_chain io_copy io_copy_buf io_join io_lines io_mem_stream io_read
io_read_buf io_read_exact io_read_int io_read_line io_read_to_end io_read_to_string io_read_until io_repeat io_sink io_split io_take
io_util_empty io_write io_write_all io_write_all_buf io_write_buf io_write_int macros_join macros_pin macros_rename_test macros_select
macros_test macros_try_join task_local task_join_set sync_mutex sync_mutex_owned sync_rwlock sync_once_cell sync_watch sync_semaphore sync_broadcast
fs fs_canonicalize_dir fs_copy fs_dir fs_file fs_link fs_open_options fs_remove_dir_all fs_remove_file fs_rename fs_try_exists fs_write
tcp_accept""".split()

# All but `time_delay_queue`, which needs the clock to stand still, and `panic`, which sets the panic hook of the process.
UTIL_FILES = """abort_on_drop codecs compat context framed framed_read framed_stream framed_write future io_inspect io_read_arc
io_reader_stream io_simplex io_sink_writer io_stream_reader io_sync_bridge io_write_all_vectored length_delimited mpsc poll_semaphore
reusable_box spawn_pinned sync_cancellation_token task_join_map task_join_queue task_tracker udp""".split()

# What gatotkaca-web does not need, and the shim therefore does not have. A test that uses one of these is left out.
MISSING = [
    r"yield_defers_until_park_inner|(?<!std::)sync::Barrier|(?<!:)\bBarrier::new|LocalSet|start_paused|time::pause|[^_]advance\(ms|stream_with_interval",
    r"\.(try_)?reserve(_many)?\(|\.try_reserve_owned\(|\.(recv|poll_recv)_many\(|\.(blocking_\w+|send_timeout|downgrade)\(",
    r"\.notified_owned\(",
    r"\.(peek|poll_peek|try_peek)\w*\(|\.on_thread_\w+\(|\.name\(|zero_linger",
]
# The same, where another type of the shim has a method of that name.
MISSING_IN = {
    **dict.fromkeys(["tcp_echo", "tcp_shutdown"], r"\.split\("),
    "sync_once_cell": r"time::(pause|advance)",
    "udp": r"\.(poll_(recv|send)|poll_peek\w*|try_(recv|send)\w*|readable|broadcast)\(",
    # `into_std`: only TCP streams have it, since gatotkaca-web does not need it of a Unix stream. The one test that uses it is Linux's.
    "uds_stream": r"\.(try_\w+|readable|writable|poll_(read|write)_ready|into_std)\(|create_pair",
}
# Tests by name, for any other reason.
SKIP = {
    "rt_basic": {
        "timeout_panics_when_no_time_handle": "a snap runtime always has timers",
        "panicking_deferred_waker_does_not_abort_or_drop_other_wakes": "about how tokio puts off the wake-up of `yield_now`",
    },
    "rt_worker_index": {
        "worker_index_handle_block_on_current_thread": "with snap `Handle::block_on` runs the tasks of a current-thread runtime, too, so it is on the worker"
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
HELPERS = r"""^use tokio::sync::Barrier;$|^( *)(async )?fn (advance_time_and_set|yield_defers_until_park_inner|create_pair|read_until_pending|write_until_pending)\b.*?^\1}$|^(///[^\n]*\n)*macro_rules! test .*"""

# Items for which the shim has a longer way: it has only what gatotkaca-web needs.
REPLACE = [
    # A runtime that is not leaked: seen by a task that goes with it instead of by a hook.
    (
        r"\.on_thread_start\(move \|\| {\s*let _ = &m;\s*}\)\s*\.build\(\)\s*\.unwrap\(\);",
        ".build().unwrap(); rt.spawn(async move { std::future::pending::<()>().await; drop(m) });",
    ),
]

def source(name):
    for path in glob.glob(os.path.expanduser(f"~/.cargo/registry/src/*/{name}")):
        return pathlib.Path(path)
    sys.exit(f"FAIL  no sources of {name}: cargo has not fetched them")


ATTRIBUTE = re.compile(r"^(\s*)#\[(?:test|(?:tokio::test|maybe_tokio_test)(?:\(.*\))?)\]\s*$")
FUNCTION = re.compile(r"\s*(pub )?(async )?fn ")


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
    """`text` without the skipped tests."""
    skip = dict(SKIP.get(name, {}))
    lines, out, at, ran, left = text.splitlines(), [], 0, 0, 0
    while at < len(lines):
        attribute = ATTRIBUTE.match(lines[at])
        if not attribute:
            out.append(lines[at])
            at += 1
            continue
        indent = attribute.group(1)
        head = next(i for i in range(at + 1, len(lines)) if FUNCTION.match(lines[i]))
        # A test may stand on one line.
        end = head if lines[head].endswith("}") else next(i for i in range(head, len(lines)) if lines[i].rstrip() == indent + "}")
        body = lines[at + 1 : end + 1]
        test = re.search(r"fn ([$\w]+)", lines[head]).group(1)
        at = end + 1
        whole = "\n".join(lines[at - len(body) - 1 : at])
        if skip.pop(test, None) or any(re.search(missing, whole) for missing in [*MISSING, MISSING_IN.get(name, "$.")]):
            left += 1
            while out and out[-1].startswith((indent + "#[", indent + "//")):
                out.pop()
            continue
        ran += 1
        out += [lines[at - len(body) - 1], *body]
    if skip:
        sys.exit(f"FAIL  {name}: SKIP names tests that are not there: {' '.join(skip)}")
    text = re.sub(HELPERS, "", "\n".join(out), flags=re.M | re.S)
    # Assertions about types that the shim does not have.
    text = re.sub(r"^impl<.*> Assert\w+ for mpsc::(Permit|PermitIterator|WeakSender|WeakUnboundedSender)<.*\{\}$", "", text, flags=re.M)
    for pattern, by in REPLACE:
        text = re.sub(pattern, by, text)
    return text, ran, left


def main(directory):
    tokio, tokio_util, tokio_test = source("tokio-1.55.1"), source("tokio-util-0.7.20"), source("tokio-test-0.4.6")
    directory.mkdir(parents=True, exist_ok=True)

    def write(path, text):
        path = directory / path
        path.parent.mkdir(parents=True, exist_ok=True)
        # Unchanged files keep their time, so cargo does not build them again.
        if not path.exists() or path.read_text() != text:
            path.write_text(text)

    features = 'features = ["fs", "io-util", "macros", "net", "rt-multi-thread", "sync", "time"]'
    package = 'version = "0.0.0"\nedition = "2021"\npublish = false\n'
    write(
        "Cargo.toml",
        f'[workspace]\nmembers = ["tokio-test"]\n[package]\nname = "tokio-tests"\n{package}autotests = false\n'
        # By tokio's names: its tests ask for them.
        '[features]\ndefault = ["full", "codec", "compat", "fs", "io", "io-util", "join-map", "macros", "net", "rt", "rt-multi-thread", "sync", "time"]\n'
        'full = []\ncodec = []\ncompat = []\nfs = []\nio = []\nio-util = []\njoin-map = []\nmacros = []\nnet = []\nrt = []\nrt-multi-thread = []\nsync = []\ntime = []\n[dev-dependencies]\n'
        f'tokio = {{ path = "{SHIM}", {features} }}\ntokio-test = {{ path = "tokio-test" }}\n'
        f'tokio-util = {{ {util()}, features = ["full"] }}\n'
        'async-stream = "0.3"\nbytes = "1"\nfutures = "0.3"\nfutures-core = "0.3"\nfutures-io = "0.3"\nfutures-sink = "0.3"\nfutures-test = "0.3"\n'
        'futures-util = "0.3"\nlibc = "0.2"\nrand = "0.9"\npin-project-lite = "0.2"\ntokio-stream = "0.1"\ntempfile = "3"\n'
        # The shim names snap by its version, which is that beside it and not the one on crates.io (docs/QA.md, R105).
        f'[patch.crates-io]\ntokio = {{ path = "{SHIM}" }}\nadaptif-gatotkaca-snap = {{ path = "{SHIM.parent}" }}\ngatotkaca-snap-core = {{ path = "{SHIM.parent}/gatotkaca-snap-core" }}\n'
        '[[test]]\nname = "tokio_tests"\npath = "tests/all.rs"\n[profile.dev]\ndebug = "line-tables-only"\n',
    )
    write("src/lib.rs", "")
    write(
        "tokio-test/Cargo.toml",
        f'[package]\nname = "tokio-test"\n{package}[dependencies]\ntokio = {{ path = "{SHIM}", {features} }}\n'
        'tokio-stream = "0.1"\nfutures-core = "0.3"\n',
    )
    for path in (tokio_test / "src").glob("*.rs"):
        write(f"tokio-test/src/{path.name}", path.read_text())

    total, skipped, modules = 0, 0, []
    for name in [*FILES, *(f"util_{name}" for name in UTIL_FILES)]:
        origin = tokio_util / "tests" / f"{name.removeprefix('util_')}.rs" if name.startswith("util_") else tokio / "tests" / f"{name}.rs"
        text, ran, left = convert(name, origin.read_text())
        total, skipped = total + ran, skipped + left
        # A crate of its own became a module.
        text = without_inner_attributes(text)
        text = re.sub(r"\bcrate::", f"crate::{name}::", text)
        write(f"tests/{name}/mod.rs", text)
        modules.append(f"mod {name};")
        for support in (tokio / "tests" / "support").glob("*.rs"):
            write(f"tests/{name}/support/{support.name}", support.read_text())
    write("tests/all.rs", "#![allow(warnings, clippy::all)]\n" + "\n".join(modules) + "\n")
    print(f"{total} tests of tokio's and tokio-util's from {len(modules)} files; {skipped} left out, for what the shim does not have")


if len(sys.argv) != 2:
    sys.exit(__doc__)
main(pathlib.Path(sys.argv[1]))
