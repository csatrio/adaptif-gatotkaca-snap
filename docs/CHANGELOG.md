# CHANGELOG

What each tag changed, newest first.

## [0.4.0] - 2027-01-01

The member crates have new names, and two of them are gone (`docs/QA.md`, R115, R116, R120): the two beside the library are `gatotkaca-snap-contracts` and
`gatotkaca-snap-core` (the former `gatotkaca-snap-io`, with the task of `gatotkaca-snap-task` as its module `task`); what drove the timers, `gk-snap-timer`, is the module
`timer` of `gatotkaca-snap-core`. The library keeps its name, and its interface is as in 0.3.0. The package `tokio` is 1.55.1+snap.7.

### Added
- A short `README.md` for each of the two member crates: `gatotkaca-snap-contracts` and `gatotkaca-snap-core`.
- `loom-models/`, and `just loom`: loom models of the task of `gatotkaca-snap-core`, of its reactor (`docs/QA.md`, R117) and of the executor (`docs/QA.md`, R118).
  91 models, each a race of two or three operations in every order: waking, joining and cancelling a task; waiting for a source against its events, its removal and the end of
  the reactor; a `Parker` against what wakes it; the queues and the list of workers that sleep; the cancellation token; a whole executor on threads of loom, with the shipped
  task and the shipped `Parker` under it: a task that comes, is woken or has its event seen while the worker goes to sleep; two workers; `block_in_place`; `block_on` against
  another `block_on` and against a shutdown; the thread of pinned tasks; a thread that the pool does not get; each of them against the shutdown. They compile the shipped files
  with loom's types. Nothing of it is in a build of snap.
- The hunts with them (2027-01-01) found no bug in the shipped code. Each model was seen to fail on a change of the line it guards: 28 such changes in the first, of which
  24 fail a model, the other four changing nothing that can be seen or needing no race (`docs/TODO.md`); and 45 in the second, made to `raw.rs`, `queues.rs`, `executor.rs`,
  `block_on.rs` and `cancellation.rs`, of which 39 fail one, the other six changing nothing that a model can assert (`docs/TODO.md`). The second found three faults of loom
  instead, which the models now go around (`docs/GOTCHAS.md`).

### Changed
- **Breaking, for who names a member crate itself.** Its folder has the name of the crate.

| Until 0.3.0 | From 0.4.0 |
|---|---|
| `adaptif-gatotkaca-snap-contracts` (`contracts/`) | `gatotkaca-snap-contracts` |
| `adaptif-gatotkaca-snap-io` (`io/`) | `gatotkaca-snap-core` (`gatotkaca-snap-core/`) |
| `adaptif-gatotkaca-snap-task` (`task/`) | `gatotkaca_snap_core::task` (module of `gatotkaca-snap-core`) |
| `gk-snap-timer` (`timer/`) | `gatotkaca_snap_core::timer` (module of `gatotkaca-snap-core`) |

- **Breaking, for who names `gatotkaca-snap-task` or `gatotkaca-snap-io` itself.** The task is the module `task` of `gatotkaca-snap-core` (`docs/QA.md`, R120):
  `gatotkaca_snap_core::task` in the place of `gatotkaca_snap_task`, with the same names in it; and `gatotkaca-snap-io` is `gatotkaca-snap-core` in the place of
  `gatotkaca_snap_io`. The two crates are gone, and none is published for them.
- **Breaking, for who names `gk-snap-timer` itself.** It is the module `timer` of `gatotkaca-snap-core` (`docs/QA.md`, R116): `gatotkaca_snap_core::timer` in the place of
  `gk_snap_timer`, with the same names in it. The crate is gone, and none is published for it. The library's interface is as it was; its `timers::shared` and
  `TimerScope` come from there.
- The module forbids unsafe code itself, as the crate did. Its tests are `gatotkaca-snap-core/tests/timer/`, its notice is in `gatotkaca-snap-core/NOTICE`, and its rows of parity
  are in `PARITY.md`, "Who drives the timers".
- The old names are to be deleted from crates.io, and `adaptif-gatotkaca-snap` up to 0.3.0 with them. What asks crates.io for those versions, also through the `tokio` of an
  older tag, has to move to 0.4.0.
- A build on unix compiles nothing of Windows (`docs/QA.md`, R119). The crates and the sources were gated already; the test of Ctrl-C was a file of its own, which Linux built
  and started empty. It is the module `windows` of `gatotkaca-snap-core/tests/signals/` now, beside `unix`, and `just check-systems` keeps it so.
- The library names the types that its threads share state through in a module `primitives`, as the task and the reactor of `gatotkaca-snap-core` do in their modules `sync`;
  `local.rs` of the task takes its thread from `sync`. No interface and no behaviour changed.
- `gatotkaca-snap-core` (the reactor and the task) names the types that its threads share state through in modules `sync`: `src/sync.rs` and `src/task/sync.rs`. The task
  reaches the future and the awaiter's waker through `sync::UnsafeCell::access`, whose answer lives as long as the access. `Schedule` and the spawn functions are in `api.rs`.
  No interface and no behaviour changed.
- Snap's build on Linux has 11 crates, itself and its members included: one fewer, since the task is a module of core as the timer is.
- The library's tests are modules of `tests/runtime/` now (`cancellation`, `executor`, `queues`), not `src/tests/` and `src/tests.rs`; its `[lib]` has `test = false`, and its doctests stay. What those tests use that is not public is the hidden module `testing` (`docs/QA.md`, R121).

## [0.3.0] - 2027-01-01

The timers are those that the Gatotkaca runtimes share. 0.3 and not 0.2.3 because of the two breaking changes below; the library's own interface only grew. The package `tokio`
is 1.55.1+snap.6.

### Added
- Runtimes that use [`adaptif-gatotkaca-timers`](https://crates.io/crates/adaptif-gatotkaca-timers) can put timers into each other's wheels (`docs/QA.md`, R114):
  `SnapHandle::timer_wheel` gives the wheel of snap's timer thread, and `with_wheel`, on `Sleep`, `Timeout`, `Interval` and `Deadline`, takes that of another runtime. That crate is
  re-exported as `timers::shared`.
- `gk-snap-timer` implements the contracts of that crate: `GlobalTimer` is a `TimerGlobal`, and `LocalDriver`, the guard of a thread that polls, a `TimerLocal`.

### Changed
- The timers are those of `adaptif-gatotkaca-timers`, on the standard library alone. How the timers of the library behave is the same. One more crate: 13 on Linux.
- **Breaking, for who names `gk-snap-timer` itself**: it only drives timers, and has no unsafe code any more. Its `Timer`, `TimerHandle`, `TimerWheel` and errors are those of
  `adaptif-gatotkaca-timers`, re-exported as `gk_snap_timer::shared`: `Stopped` is `TimerError::Stopped`, `TimerWheel::process` is `fire_due`, and a timer does not know its
  `TimerScope`: a local one is given to `GlobalTimer::settle` before each poll and reset. The thread is a `TimerThread`, which stops when it is dropped; `GlobalTimer` names it, and
  can be cloned. It has no mutex of its own.
- **Breaking, in `adaptif-gatotkaca-snap-io`:** `Reactor::with_timers` takes a `GlobalTimer`, and `Reactor::timers` gives it.
- Timeouts cost less, most of all on many threads at once: a local timer is made in the wheel of its thread (`GlobalTimer::timer_in`) and not moved there, and `GlobalTimer` is
  one pointer (`docs/NOTES.md`). `just bench` has two cases for it, `limit` and `limits`.

### Fixed
- `gk-snap-timer`: a thread that ended with a leaked `LocalDriver` left who waited for its timers asleep. They are woken now
  (`a_thread_that_ends_with_a_leaked_guard_wakes_who_waits_for_its_timers`). Nothing of snap leaks one.

### Tests
- The tests of the wheel are in the repository of `adaptif-gatotkaca-timers`; those of what drives it are in `timer/tests/timer/`, one binary. `just miri` covers `task` alone.

## [0.2.2] - 2026-12-30

### Changed
- The packages no longer carry their tests: `tests/` of `contracts`, `io`, `task` and `timer`, and `src/tests.rs` and `src/tests/` of the library, whose `tests/` was
  left out before. No build of a dependent ever compiled them (they are behind `cfg(test)`, or files of `tests/`), so only the download is smaller. `cargo test` needs
  the repository, not a package.
- A simplification pass over every crate, with no change of behaviour or interface.
- `adaptif-gatotkaca-threadpool` 0.5.1, which no longer depends on `crossbeam-utils`: 12 crates on Linux, its own included, as the README says.

## [0.2.1] - 2026-12-30

### Fixed
Of the bug hunt of 2026-12-30, in the executor, the queues and the timers. Each has a test that failed before.
- Dropping a `CancellationToken` at the end of a long line of `child_token`s, each the last owner of its parent, overflowed the stack and ended the process, with the
  200,000 of the test on a thread of 2 MB. The parents are now dropped one after the other (`a_long_line_of_descendants_is_dropped_without_a_deep_stack`).
- `gk-snap-timer`: a `LocalDriver` that was dropped while a `Suspended` of its thread lived panicked with "attempt to subtract with overflow", in a destructor; without
  overflow checks the thread counted as one that drives its timers while it was suspended, so a local timer set then was in a wheel that nobody drove. The guards may now go
  in any order (`a_driver_that_goes_while_the_thread_is_suspended_stays_gone`). Nothing of snap dropped them so.
- A worker that takes tasks from the shared queue along, every 64th time, told the others of it only after it had polled its next task. A worker that fell asleep
  while they were on their way slept through that poll, however long it took
  (`what_a_worker_takes_from_the_shared_queue_in_passing_is_announced_before_its_next_poll`; found by reading, and the race itself was not reproduced).
- A test of `gk-snap-timer`, `it_steps_in_for_threads_that_do_not_come_back`, failed in one of 36 runs of `just stress`: it expected a timer of a few milliseconds
  to be still in the wheel of its thread a moment later (`docs/GOTCHAS.md`). The code was right.

### Documentation
- The README says that `block_in_place` with `block_on` of a newly spawned task can deadlock, also with the default limit of blocking threads, and which arguments make an
  interval panic.

## [0.2.0] - 2026-12-30

### Added
- `gk-snap-timer` (`timer/`): a timer wheel ported from monoio-gatotkaca (`docs/QA.md`, R95), for each thread and for all.
- `timers::TimerScope`, and `with_scope` on `Sleep`, `Timeout`, `Interval` and `Deadline`: whether the thread that polls it drives a timer, or
  the runtime's timer thread (R96).

- `read_buf` and `poll_read_buf` on streams and their read halves, `recv_buf` and `recv_buf_from` on datagram sockets, `read_buf` and
  `read_buf_at` on `fs::File`: into a `BytesMut` (on sockets any `BufMut`), without zeroing and without a copy (`docs/QA.md`, R98). In `io`
  the functions beneath: `recv_buf`, `recv_buf_from`, `recv_buf_from_unix`, `read_buf`, `read_buf_at`.
- The sockets of `net` have the methods of std's, `async` where they can wait, and are made by `bind`, `connect`, `pair`, `unbound` and `from_std` of their own
  (`docs/QA.md`, R101). Also: `Clone`, `try_clone`, `into_std`, limits of time, `set_nonblocking`, `readable`, `writable` and their `poll_` forms, `AsFd` or
  `AsSocket`.
- `contracts::socket`, with `SocketOptions` for TCP, UDP and Unix sockets, and `net::ApplyOptions` to set them on any socket (R102). In `io`: `listen_tcp`,
  `bind_udp`, `listen_unix`, `bind_unix_datagram`, `open_tcp`, `open_unix`, `start_unix`, `accept_tcp`, `time_limits`, `Reactor::with_timers`.
- `contracts::error::SnapError`: every error that snap's own code makes (R103).
- `tokio-shim`: tokio's macros. `select!`, `join!`, `try_join!`, `#[tokio::main]` and `#[tokio::test]` by the new feature `macros`, `task_local!` by `rt`; also
  `runtime::Builder::build_local` (R106). `just test-tokio` runs tokio's tests with their own `#[tokio::test]`.
- `tokio-shim`: what `salvo` needs, with every feature (R107): `sync::{Mutex, RwLock, OnceCell, broadcast}`, the whole of `watch`, `JoinSet`, `fs` for writing, `bind` of
  the sockets, `poll_accept`, `Handle::block_on` (R109) and more, as listed in the changelog of `adaptif-gatotkaca-tokio-shim`; and the feature `full` (R108).
- `just test-salvo`. `just test-tokio` runs those of tokio's and tokio-util's tests that the shim has everything for: 978.
- `poll_accept` of `net::TcpListener` and `UnixListener`, `SnapHandle::block_on` and `SnapHandle::may_block`.
- `JoinError::refusal`: why there was no thread for a task that was cancelled for that; also its `source`, and in its text. `task`:
  `Runnable::refuse`.

### Changed
- `tokio-shim`: an application patches only `tokio`, and no longer snap itself (`docs/QA.md`, R105). The API is in `adaptif-gatotkaca-tokio-shim` now, and
  this crate implements it on snap (R104). It follows tokio 1.55.1. `just check-vendored` is gone: the copied files, and their check, are there.
- `tokio-shim`: `TcpListener`, `JoinHandle` and the like are aliases of generic types, which shows in messages of the compiler. A task that panicked or was cancelled
  while it looked up a name or read a file gives the text "task panicked" or "task was cancelled".
- The reactor polls with `mio` 1.2.6 instead of `polling` (`docs/QA.md`, R92). Nothing of the interface changed.
- Timers are on timer wheels. Timeouts and deadlines are driven by the thread that polls them; sleeps, intervals
  and timed callbacks by a new thread, `snap-timer` (R96), which also fires what a thread that computes or blocks has not fired in time (R110).
- On Linux a timer may be up to about 2 ms late, where it was some µs: the wheel and `mio` count whole milliseconds (R93, R96).
- **Breaking:** `net::TcpStream`, `TcpListener`, `UdpSocket` and the Unix ones are the sockets in the shape of std's. What `SnapNet` makes is the same socket in the shape of the
  interface (`net::AsInterface`), with the calls it had. Whoever names the type of such a socket writes `<SnapNet as GatotkacaNet>::TcpStream`, or turns it into the other
  with `into()`. An error of the compiler says where.
- **Breaking:** `Stream::socket` gives the `Async` itself, not an `Arc` of it. In `io`, `bind_tcp` takes `&SocketOptions` and a backlog; `ListenConfig`, `TcpOption` and
  `set_tcp_option` are gone, and `SocketOptions` does their work.
- A TCP connection within the machine is not waited for, as it is there when `connect` returns (unix), and on Linux and FreeBSD an accepted or opened socket is non-blocking from the
  start: about four system calls less for each connection, counted with strace.
- **Breaking:** snap's own errors do not allocate, and have the text of their kind instead of one of their own (R103). Some have another kind: after the shutdown of
  the runtime `NotConnected`, and for a file or a name without a thread, or a socket with another handle, `ResourceBusy`, and for more runtimes that listen for
  signals than there are places `QuotaExceeded`; all were `Other`.
- A connect that a `send_timeout` ended has the system's number for `WouldBlock`, `EAGAIN` on Linux.
- On Windows the `backlog` of a listener counts.
- `io` calls `libc` instead of `rustix` on unix (R94).
- `adaptif-gatotkaca-runtime` 0.7.0 and `adaptif-gatotkaca-threadpool` 0.5.0 (`docs/QA.md`, R100). `BlockingExecutor` is now in
  `adaptif-gatotkaca-threadpool-interface`, so whoever calls `blocking_pool()` takes the trait from there.
- Snap's build on Linux has 13 crates, itself and its members included. `polling`, `rustix` and what only they brought are gone;
  `adaptif-gatotkaca-threadpool-interface` and `adaptif-gatotkaca-arc`, which were parts of the thread pool's crate, are new.

- Receives and file reads no longer zero the spare capacity of the buffer first, in the shim neither; with 1 MiB of it a small TCP read takes
  less than half the time (`docs/NOTES.md`). Files on Windows, and Unix datagrams with their sender, still do.
- `send_bytes` and `send_bytes_to` of datagram sockets send from the `Bytes` itself; they copied it into a `Vec`.
- `File::read_bytes_at` goes to the blocking pool once, and not for each read.
- `io`, on Windows: `recv_cut` and `recv_from_cut` take a `BufMut` instead of a slice.

### Fixed
- `block_in_place` runs its closure without the budget of the task. With it another executor in there, such as `futures::executor::block_on`, found the budget used up in every poll,
  and the thread span for ever.
- `JoinHandle::id` and `AbortHandle::id` are numbers of the process and not of the runtime: tasks of two runtimes in one `JoinSet` could have the same.
- `tokio-shim`: what version 2.1.0 of `adaptif-gatotkaca-tokio-shim` fixes, among it a lost message of `mpsc`. And `blocking_lock` in the `block_on` of a current-thread runtime panics, as in tokio,
  where it waited for ever for a task of that runtime. A `timeout` that another executor waits for inside of a task fires. `tokio-shim/tests/regressions.rs` has a test for each.
- A local task (`spawn_local`) was cancelled as if the system had refused its thread (`docs/QA.md`, R97), though none was refused: with a small `max_blocking_threads`, while a
  thread that had given its place away in `block_in_place` was still on its way out. It waits for that thread now.
- A worker that waited in `block_in_place` for a task waited for ever if there was no other worker and the system refused the thread for its place. The blocking pool runs the task
  now (`docs/QA.md`, R111).
- `max_blocking_threads` near `usize::MAX` overflowed: a panic in a debug build, and in a release build a task pool of one thread, which refused every local task.
- A message for a full Unix datagram peer, sent by a socket whose reactor has no timers (`io`'s `Reactor::new`), waited for ever, also once there was room.
- A message for a Unix datagram socket that was full, from one that is not connected to it, was tried again without a pause until there was room: tens of thousands of times a
  second, at the cost of a whole CPU. smol does the same (`PARITY.md`, N15).
- A shutdown could hang for ever if a task held a socket that another task waited for: the socket woke that task under a lock of the
  reactor, and the task was dropped right there, with a socket of its own.
- On a current-thread runtime a local task (`spawn_local`) that woke another task did not wake the thread in `block_on`, which slept on.
- A task whose thread the system refuses waited for ever: a local task (`spawn_local`), and on a pool runtime any task, if the thread of the
  local tasks had the only one. It is cancelled, and the next one tries again (`docs/QA.md`, R97).
- A blocking call or a local task that was cancelled because the system refused a thread did not say so. `JoinError` now has the reason.
- If the poller refuses to watch a socket again, everybody who waits for it hears of it; some waited for ever (`PARITY.md`, N14).
- A waker that panics when a token is cancelled no longer keeps the others from being woken, nor stops a shutdown half-way.
- `SnapRuntime::shutdown` inside of the `block_on` of a current-thread runtime waited for tasks that nobody ran: for ever, or until its timeout.
  So did a `block_on` in `block_in_place` there. The thread now runs the tasks where it waits, also inside of another wait.
- Dropping a runtime in a waker could hang for ever, if a worker woke it in its turn to poll: it joined the runtime's own thread, which waited
  for that turn.
- A thread in `block_on` of a current-thread runtime that another thread runs left a waker behind each time, until that other thread was done.
- Dropping a `task_local::Scope` panicked while the value of its key was looked at, and in the destructor of a thread-local, where that ended the
  process.
- `tokio-shim`: a waker that panics no longer keeps those behind it waiting for a `Semaphore`, a `Notify` or room in a channel (`PARITY.md`, L4).
- On Windows a waker that panics on a signal no longer ends the process. Found by reading; no test covers it.

### Removed
- `io`: `Reactor::insert_timer` and `remove_timer`. `gk-snap-timer` has the timers.

## [0.1.1] - 2026-12-27

Nothing of 0.1.0's interface changed or went.

### Added
- `tokio-shim` drives `reqwest`: `sync::watch`, `fs::File` for reading (feature `fs`), `TcpSocket::from_std_stream` with `connect` and the
  buffer sizes, `UnixStream::connect`. Not its features `http3` and `hickory-dns`, nor named pipes on Windows (`docs/QA.md`, R90).
- `io`: `Async::<TcpStream>::connect_socket`, for a socket that the caller opened, and `set_tcp_option`.
- `just test-reqwest`.
- `README.md` says how an application uses `tokio-shim`, and runs `reqwest` on a `SnapRuntime`.
- `SnapHandle` implements `contracts::task::Spawn`.
- `io`, on Windows: `recv_cut` and `recv_from_cut`, which receive a UDP datagram and cut one that is longer than the buffer.
- `just check-msrv`: the libraries build with Rust 1.89.
- A test that Ctrl-C reaches a listener on Windows.
- The benchmark and build times on Linux (`docs/NOTES.md`).

### Changed
- The tests run on Linux and on Windows.
- `just stress`, `just miri`, `just test-parity`, `just test-tokio` and `just check-vendored` pass on Linux.
- Of tokio's tests that exist only on Linux, `just test-tokio` leaves out two: `epollhup` (`docs/QA.md`, R50) and `abstract_socket_name`,
  which uses `UnixStream::into_std`.
- `gatotkaca-web`'s suite passes on snap on Linux, but for three tests that fail or are flaky on the real tokio too: they are left out by
  name, and every run says so (`docs/QA.md`, R80).
- The names of `gatotkaca-web`'s tests that pass on the real tokio are kept for each system.
- `just check-cross` lints macOS too.
- `docs/QA.md` records that there is no TLS (R33) and that receives zero the spare capacity (R34).

### Fixed
- On Windows, a receive of a UDP datagram longer than the spare capacity of the buffer gave an error and lost what fitted; it is cut, as the
  runtime interface says and as on unix.
- A cancellation token no longer clones the waker of a waiting task under its lock.
- Six tests that could fail on a busy machine, since they did not wait for what they asserted, started their stopwatch after the timer, or
  yielded in each of 20,000 steps.

## [0.1.0] - 2026-12-26

The first release: `adaptif-gatotkaca-snap`, with its crates `-contracts`, `-task` and `-io`.

### Added
- Workspace, `contracts` crate, rules, documents and recipes.
- License files (`MIT OR Apache-2.0`).
- Dependencies: `adaptif-gatotkaca-runtime` 0.6.0, `adaptif-gatotkaca-threadpool` 0.4.0.
- `PARITY.md`: how smol operates and what snap does.
- The crate `task`: a future, its state and its output in one allocation, adapted from `async-task`. `just miri`.
- `SnapRuntime` and `SnapHandle`: tasks on one pool, blocking calls on another, tasks pinned to a thread, a runtime of the calling
  thread, cancellation tokens, a cooperative budget, graceful and forced shutdown.
- The crate `io`: the reactor, sockets, timers, signals and readiness on one admin thread, adapted from `async-io` and `async-net`.
- The interface `adaptif-gatotkaca-runtime` 0.6.0: `SnapRuntime`, `SnapHandle`, `SnapFs`, `SnapNet`, timers, signals, task-locals. No TLS.
- `just stress`: every test binary over and over, all at once.
- `tokio-shim/`: the part of tokio 1.55's API that `gatotkaca-web` needs, on snap. `just test-tokio` runs tokio's own tests on it, `just
  test-web` those of `gatotkaca-web`; both fail if the real tokio is in the build.
- `SnapRuntime::stop_and_wait`, `SnapHandle::{reactor, is_driven_here}`, `budget::without`.
- `just test-web`: the whole suite of `gatotkaca-web`, the long tests too, compared by name with those that pass on the real tokio.
- `just test-web-direct`: the tests of `gatotkaca-web` that have an engine, HTTP/1 to HTTP/3, with their servers on snap's own interface.
- `just bench`: snap against the real tokio and smol, speed and build times.
- `web-tests/`, `just test-parity`: the same cases on async-net and on snap. `just check-cross`: Windows, Linux and FreeBSD.

### Changed
- The tests of the library, and those of `io`, are one binary each; `just check-tests` sees that none is left out.
- A task woken by a running task runs next on the same thread, after that poll, as in tokio.
- Shutting down a stream twice is no error, as in tokio.
- A thread that waits polls for I/O, timers and signals itself, as in smol; the admin thread steps in when nobody does. A round trip over TCP
  takes 12.8 µs instead of 17.6.
- The workers start with the first task.
- Each worker has a lane of tasks, and the others steal from it. The one queue behind a lock is for overflow and for other threads.

### Fixed
- `task`: an awaiter whose waker panics when woken and again when dropped aborted the process; one whose waker panics when cloned lost
  its wake-up. Both found by tokio's tests.
- A timer or deadline that was set to an earlier time woke its task at once, for nothing. An HTTP/3 server on snap's own interface then now
  and then sent what belongs together in two packets, and a page in Chrome fell silent for 30 s (21 of 100 runs; none of 100 since). Found by
  `just test-web-direct`; the shim did not show it.
- A future dropped by the shutdown finds its runtime (`SnapHandle::try_current`).
- The future of `block_on` has a budget on a runtime with a pool too.

## Retired decisions

- Retired: R95 (`gk-snap-timer` is the timer wheel of monoio-gatotkaca, with unsafe code), by the user's decision of 2026-12-31; R114 is in its place.
- Retired: R112 (`gk-snap-timer` drives the timers of `adaptif-gatotkaca-timers`, with a `Timer` and a `TimerHandle` of its own) and R113 (a module of `io` drives them, without a
  crate), by the user's decisions of the same day; R114 is in their place.
- Retired: R36 (`just check-msrv` before a phase ends), and with it the same rule for `just check-cross`, by the user's decision of 2026-12-30: other systems are a bonus (`AGENTS.md`,
  rule 7). The recipes stay, for whoever wants them.
- Retired: R91 (applications patch `adaptif-gatotkaca-snap` to the tag of the shim, too), by the user's decision of 2026-12-29; R105 is in its place.
- Retired: R99 (threads from a pool of our own on std, `src/pool.rs`), by the user's decision of 2026-12-29, on the day it was made and before any
  release; R100 is in its place. The code is in commit `a083225`.
- Retired: R37 (a GitHub Actions workflow), by the user's decision of 2026-12-27; the workflow was removed.
