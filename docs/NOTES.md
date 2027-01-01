# NOTES

Anything that fits none of the other documents.

## Benchmark, 2026-12-26

`just bench 3` on an Apple M3 (4 fast and 4 slow cores), 16 GB, macOS 15, Rust 1.100.1, release profile. Snap with waiting threads that poll and a lane
for each worker (`PARITY.md`, T1, T2, T5, E3), tokio 1.55.0, smol 2.0.2 with `SMOL_THREADS` set to the same number of threads. The median of 3
processes, with the least and the most in brackets. Smaller is better everywhere. Client and server share the runtime, over the loopback;
nothing here says how it is on another system.

One thread for tasks:

| | snap | tokio | smol |
|---|---|---|---|
| spawn and await a task, ns | 171 (170–176) | 349 (348–358) | 138 (135–139) |
| poll a task that is ready again, 64 tasks, ns | 32.1 (31.9–32.1) | 222 (222–222) | 58.5 (56.9–58.8) |
| one task wakes another, 1 pair, ns | 43.0 (42.8–43.2) | 83.4 (83.4–83.5) | 71.4 (67.1–72.4) |
| one task wakes another, 64 pairs, ns | 43.0 (43.0–43.4) | 83.8 (83.5–83.9) | 73.9 (73.8–74.1) |
| TCP round trip, 1 connection, median, µs | 12.6 (12.6–12.7) | 14.2 (14.1–14.2) | 12.7 (12.7–12.7) |
| TCP round trip, 1 connection, 99th percentile, µs | 17.1 (17.0–17.3) | 18.0 (17.8–18.0) | 17.4 (17.4–17.5) |
| TCP round trip, 64 connections, 99th percentile, µs | 414 (413–416) | 372 (364–398) | 418 (416–419) |
| time per round trip, 64 connections together, µs | 6.18 (6.16–6.19) | 5.40 (5.30–5.47) | 6.23 (6.22–6.25) |
| TCP round trip while a task of another connection computes, median, µs | 5076 (5073–5079) | 5068 (5068–5070) | 5075 (5075–5084) |
| the same, 99th percentile, µs | 5085 (5082–5091) | 5089 (5089–5108) | 5088 (5083–5122) |
| a timer while another task computes: late by, median, µs | 18253 (18253–18253) | 18999 (18999–19000) | 18250 (18240–18251) |
| the same, 95th percentile, µs | 18256 (18255–18259) | 19032 (19031–19088) | 18253 (18252–18253) |
| 10,000 timers: late by, median, µs | 5.42 (5.00–5.62) | 750 (749–753) | 4.25 (4.17–4.29) |
| 10,000 timers: late by, 99th percentile, µs | 26.2 (26.1–26.3) | 1257 (1255–1265) | 23.4 (23.3–23.4) |
| a timeout that does not fire, ns | 70.9 (70.7–71.0) | 48.1 (48.1–49.7) | 104 (103–105) |
| a blocking call, there and back, µs | 2.34 (2.33–2.34) | 4.63 (4.44–4.64) | 3.80 (3.76–3.82) |

Eight:

| | snap | tokio | smol |
|---|---|---|---|
| spawn and await a task, ns | 431 (414–432) | 256 (254–257) | 509 (507–511) |
| poll a task that is ready again, 64 tasks, ns | 83.7 (83.5–84.2) | 50.3 (50.2–50.4) | 236 (236–237) |
| one task wakes another, 1 pair, ns | 67.3 (67.0–67.7) | 66.1 (64.2–66.6) | 279 (197–280) |
| one task wakes another, 64 pairs, ns | 92.3 (92.0–92.6) | 17.6 (17.4–17.7) | 213 (178–213) |
| TCP round trip, 1 connection, median, µs | 12.7 (12.7–12.7) | 14.2 (14.1–14.2) | 17.5 (17.5–17.5) |
| TCP round trip, 1 connection, 99th percentile, µs | 17.1 (16.5–17.1) | 17.5 (17.2–18.0) | 23.8 (23.7–24.2) |
| TCP round trip, 64 connections, 99th percentile, µs | 489 (476–512) | 405 (402–408) | 637 (632–643) |
| time per round trip, 64 connections together, µs | 5.10 (5.02–5.12) | 3.78 (3.70–3.81) | 5.90 (5.83–5.94) |
| TCP round trip while a task of another connection computes, median, µs | 13.5 (13.0–13.7) | 13.6 (13.2–13.7) | 24.9 (22.0–25.3) |
| the same, 99th percentile, µs | 17.8 (17.1–18.1) | 17.8 (16.5–18.3) | 29.2 (29.2–29.7) |
| a timer while another task computes: late by, median, µs | 439 (438–439) | 18998 (18998–18998) | 436 (435–436) |
| the same, 95th percentile, µs | 442 (442–442) | 19024 (19021–19024) | 442 (441–446) |
| 10,000 timers: late by, median, µs | 5.25 (5.21–5.38) | 742 (740–742) | 6.21 (6.17–6.21) |
| 10,000 timers: late by, 99th percentile, µs | 25.6 (25.5–25.7) | 1246 (1242–1248) | 25.2 (24.9–25.3) |
| a timeout that does not fire, ns | 70.8 (70.8–70.9) | 60.2 (59.9–60.5) | 213 (211–215) |
| a blocking call, there and back, µs | 2.47 (2.41–2.72) | 5.23 (5.17–5.25) | 5.14 (5.12–5.22) |

tokio's timers count whole milliseconds, by design.

Against snap at phase 7, where one thread polled and all tasks shared a queue: with 8 threads a TCP round trip took 17.6 µs, one of 64
connections 6.89, a wake 152 ns with 1 pair and 218 with 64, a timeout 201 ns. Spawning was faster: 335 ns, and 151 with one thread.

A program that spawns one task. tokio with `fs`, `io-util`, `net`, `rt-multi-thread`, `signal`, `sync` and `time`, what snap has too, without
its macros. The first rows are without sccache: `cargo build -v` shows that no compiler call goes through it. The last two use a cache of
the benchmark's own. With everything in it snap is slower, since its crates are local paths here, which sccache does not keep.

| | snap | tokio | smol |
|---|---|---|---|
| crates it depends on | 14 | 8 | 32 |
| clean debug build, s | 1.98 (1.96–2.06) | 2.22 (2.20–2.24) | 1.86 (1.82–1.93) |
| debug build after a change to the program, s | 0.19 (0.19–0.19) | 0.19 (0.19–0.19) | 0.19 (0.19–0.19) |
| clean release build, s | 2.40 (2.39–2.43) | 3.09 (3.08–3.11) | 2.42 (2.42–2.47) |
| clean debug build, sccache emptied before, s | 2.54 (2.51–2.54) | 2.82 (2.82–2.82) | 2.61 (2.57–2.62) |
| clean debug build, everything in sccache, s | 1.03 (1.02–1.04) | 0.50 (0.50–0.50) | 0.52 (0.51–0.55) |

### Where the time of a build goes

macOS, M3, 8 cores, 2026-12-26, without sccache. A clean debug build of 1.96 s is one chain; everything else fits beside it: `libc` with its
build script until 0.6 s, `rustix` until 1.2 (0.68 s, the largest crate), `polling` and `io` until 1.4, snap until 1.8, the program. So a
crate of snap's own that is split or made smaller gains little, and only what comes before `io` counts. A prototype without `polling` and `rustix`
took 1.17 s (R30).

What snap leaves for the program to compile is small. A program that spawns 200 different tasks, built again after a change, not
incremental: snap 0.84 s, tokio 2.22, smol 0.98; in release mode 2.46, 7.04 and 3.01.

The tests of the workspace, 223, before and after they were put together (R31), medians of 5: a clean build 4.13 s, then 4.00; a run with nothing
changed 2.10, then 1.76; build and run after a change to `io` 2.90, then 2.48. What is left of the run is mostly tests that wait for real timers.

## Benchmark on Linux, 2026-12-27

`just bench 5` on AMD Ryzen 5 4600G with Radeon Graphics (6 cores, 12 threads), 38 GiB, Linux 7.0.0-56-generic, Rust 1.100.1, release profile.
Linker: mold 2.30.0, through the Justfile's RUSTFLAGS. sccache: 0.20.1. CPU governor: `schedutil`. Load before the run: 0.59, 1.65, 1.57. Snap at
`68ccac7`, tokio 1.55.0, smol 2.0.2 with `SMOL_THREADS` set to the same number of threads. The median of 5 processes, with the least and the most
in brackets. Smaller is better everywhere. These are figures of this machine; they are not to be compared with those of the M3 above. It is a
desktop with its programs open, and not the machine of "The Linux machine" below. Its `~/.cargo/config.toml` builds dependencies without debug
information in the dev profile, for all three alike.

This is the second run, kept because the load was lower (the first began at 0.75 and ended at 4.24). It is not steadier: in both, 14 of the 32
speed rows have a spread (most minus least, over the median) above 20 % for at least one of the three, most of them with 12 threads. The clean
builds are within 10 %; of the build after a change, tokio's is 14 %, which is 0.03 s.

One thread for tasks:

| | snap | tokio | smol |
|---|---|---|---|
| spawn and await a task, ns | 305 (298–307) | 315 (308–318) | 175 (174–176) |
| poll a task that is ready again, 64 tasks, ns | 88.3 (88.3–88.3) | 53.6 (53.5–57.2) | 83.5 (83.3–84.0) |
| one task wakes another, 1 pair, ns | 102 (102–103) | 73.8 (73.2–77.7) | 117 (117–117) |
| one task wakes another, 64 pairs, ns | 102 (102–102) | 72.0 (71.7–72.8) | 115 (115–116) |
| TCP round trip, 1 connection, median, µs | 15.4 (15.4–15.5) | 13.7 (13.6–13.8) | 15.6 (15.6–15.7) |
| TCP round trip, 1 connection, 99th percentile, µs | 20.7 (20.0–23.0) | 18.4 (18.3–18.8) | 20.6 (20.6–24.3) |
| TCP round trip, 64 connections, 99th percentile, µs | 1105 (1022–1485) | 952 (934–1128) | 1141 (964–1291) |
| time per round trip, 64 connections together, µs | 14.2 (13.9–15.0) | 13.1 (12.9–13.4) | 15.0 (13.7–15.4) |
| TCP round trip while a task of another connection computes, median, µs | 5068 (5066–5075) | 5036 (5028–5044) | 5073 (5066–5082) |
| the same, 99th percentile, µs | 5267 (5119–5270) | 10077 (10036–10078) | 5201 (5136–5261) |
| a timer while another task computes: late by, median, µs | 17150 (17109–17295) | 18213 (18122–18292) | 17147 (17130–17287) |
| the same, 95th percentile, µs | 17341 (17319–17369) | 18347 (18319–18411) | 17359 (17322–17376) |
| 10,000 timers: late by, median, µs | 6.12 (6.11–6.13) | 1118 (1088–1163) | 6.11 (6.06–6.15) |
| 10,000 timers: late by, 99th percentile, µs | 14.2 (11.3–15.2) | 2084 (2031–2103) | 11.3 (9.43–13.6) |
| a timeout that does not fire, ns | 131 (129–134) | 114 (113–116) | 156 (155–157) |
| a blocking call, there and back, µs | 8.77 (8.56–8.90) | 13.4 (7.79–19.8) | 12.9 (11.3–14.9) |

12 threads:

| | snap | tokio | smol |
|---|---|---|---|
| spawn and await a task, ns | 588 (480–788) | 384 (340–425) | 577 (303–606) |
| poll a task that is ready again, 64 tasks, ns | 34.5 (33.5–38.0) | 16.3 (14.8–19.8) | 127 (126–128) |
| one task wakes another, 1 pair, ns | 218 (192–244) | 134 (131–134) | 199 (169–205) |
| one task wakes another, 64 pairs, ns | 30.5 (29.8–31.4) | 14.1 (12.8–16.1) | 127 (127–128) |
| TCP round trip, 1 connection, median, µs | 15.7 (15.6–15.7) | 13.8 (13.8–13.9) | 34.1 (33.6–34.8) |
| TCP round trip, 1 connection, 99th percentile, µs | 22.2 (20.2–22.3) | 18.8 (18.2–20.7) | 50.7 (48.2–53.8) |
| TCP round trip, 64 connections, 99th percentile, µs | 913 (906–921) | 863 (853–935) | 916 (898–935) |
| time per round trip, 64 connections together, µs | 4.44 (4.37–4.70) | 3.78 (3.38–4.20) | 4.18 (4.00–4.62) |
| TCP round trip while a task of another connection computes, median, µs | 15.6 (15.6–15.7) | 14.0 (14.0–14.0) | 30.4 (30.0–30.4) |
| the same, 99th percentile, µs | 27.4 (24.8–50.4) | 28.8 (25.0–33.4) | 46.5 (46.0–51.7) |
| a timer while another task computes: late by, median, µs | 79.9 (77.4–102) | 18180 (18104–18269) | 79.7 (41.8–103) |
| the same, 95th percentile, µs | 172 (139–365) | 18320 (18277–18418) | 166 (94.4–186) |
| 10,000 timers: late by, median, µs | 13.8 (8.10–17.1) | 1089 (1068–1128) | 20.8 (14.8–22.6) |
| 10,000 timers: late by, 99th percentile, µs | 2138 (1315–2417) | 2068 (1989–2155) | 112 (63.8–124) |
| a timeout that does not fire, ns | 130 (129–131) | 135 (121–142) | 170 (157–180) |
| a blocking call, there and back, µs | 9.20 (8.30–12.9) | 10.6 (10.1–13.4) | 10.9 (9.68–17.0) |

Building a program that spawns one task:

| | snap | tokio | smol |
|---|---|---|---|
| crates it depends on | 13.0 (13.0–13.0) | 8.00 (8.00–8.00) | 33.0 (33.0–33.0) |
| clean debug build, s | 4.23 (4.22–4.32) | 4.21 (4.20–4.27) | 3.96 (3.94–4.29) |
| debug build after a change to the program, s | 0.21 (0.21–0.21) | 0.21 (0.20–0.23) | 0.21 (0.21–0.22) |
| clean release build, s | 5.00 (4.93–5.16) | 5.50 (5.47–5.57) | 4.95 (4.91–5.15) |
| clean debug build, sccache emptied before, s | 5.04 (4.93–5.07) | 5.14 (5.08–5.42) | 4.94 (4.93–5.01) |
| clean debug build, everything in sccache, s | 1.55 (1.52–1.62) | 0.63 (0.62–0.66) | 0.59 (0.57–0.59) |

Building: snap's clean debug build has the largest median of the three, by less than the spread against tokio; its clean release build is faster
than tokio's and level with smol's; with everything in sccache it is the slowest by far. Running: tokio is ahead of snap in polling, waking and
the median round trip of 1 connection, with 1 thread and with 12, and snap is ahead of smol in waking with one thread and in that round trip with
12; snap's median timer is far less late than tokio's, as smol's is, but with 12 threads the 99th percentile of 10,000 timers is as late on snap
as on tokio, and not on smol. The order of the three is that of macOS for the number of crates, for spawning, a timeout and 64 connections with
one thread, for polling and waking 64 pairs with all threads, and in that tokio's median timer is the latest. It is another one for polling and
waking with one thread and for the round trip of 1 connection (the median, and with one thread the 99th percentile too), where snap was first and
tokio is here, for the 99th percentile of the round trip while another task computes with one thread, where the three were level and tokio is far
behind snap and smol here, and for the clean builds without sccache, where snap was ahead of tokio in debug and of smol in release.

## The Linux machine, 2026-12-27

| | |
|---|---|
| Kernel | Linux 7.0.0-56-generic |
| CPU | AMD EPYC 9754 128-Core Processor, 8 cores (2 threads per core, 4 cores per socket, 1 socket) |
| Memory | 15 GiB, and 13 GiB of swap |
| Rust | rustc 1.100.1 (20ddd0171 2026-11-25); nightly for Miri: rustc 1.103.0-nightly (6f5af70d5 2026-12-25), without the `miri` component |
| just, jq, python3, shellcheck, shfmt | 1.21.0, 1.7, 3.12.3, 0.9.0, 3.8.0 |
| sccache, mold | 0.23.0, not installed |
| Installed by this work | the toolchains 1.100.1 and nightly, which `rustup` fetched when they were first called |

## The client programs of gatotkaca-web's tests on the Linux machine, 2026-12-27

`gatotkaca-web` at `9983d88`. A test whose program is missing prints `skipped:` and passes, so on this machine it proves nothing.

| Program | Looked for as | Here |
|---|---|---|
| `curl` | on the path, with HTTP/2 for `http12_socket/clients.rs`; `curl.rs` takes any | present, 8.5.0, with HTTP/2 |
| `curl` with HTTP/3 (`clients/curl.rs`) | `curl`, or one of two Homebrew paths, whose version names `HTTP3` | missing: 8.5.0 has no HTTP/3 |
| Google Chrome (`clients/chrome.rs`) | the macOS app, `/usr/bin/google-chrome`, `/usr/bin/chromium` | present, 159.0.8154.112 |
| Firefox (`clients/firefox.rs`) | the macOS app, `/usr/bin/firefox` | missing |
| `nc` | on the path | present, OpenBSD netcat 1.226-1ubuntu2 |
| `h2load` | on the path | present, nghttp2 1.59.0 |
| `node`, with `WebSocket` | on the path | present, v24.15.0, with `WebSocket` |
| `openssl` | on the path | present, 3.0.13 |
| `python3` | on the path | present, 3.12.3 |
| `gzip` (`curl/downloads.rs`, which expects it where `curl` is) | on the path | present, 1.12 |

Counted on the real tokio with `--show-output` (`--no-fail-fast`, `--lib`; long: `--release -- --ignored`):

| Run | Message | Count |
|---|---|---|
| normal | `skipped: no curl with HTTP/3 on this machine` | 4 |
| long | `skipped: no Firefox on this machine` | 4 |

### What fails on Linux on the real tokio

These three are left out of the list of Linux (`docs/QA.md`, R80). The first two failed in every run of `just web-baseline normal`, the third in
2 of 3 runs before the exclusion (it passed when the list was written).

| Test | Failed | Cause |
|---|---|---|
| `gatotkaca-web-tests http12_socket::clients::curl_is_answered_whatever_it_asks` | 3 of 3 | `curl` 8.5.0 stops sending a header of 1,000,000 bytes after 131072, also to a plain server that reads all of it |
| `gatotkaca-web-tests http12_socket::clients::nc_gets_a_whole_response_after_its_last_line` | 3 of 3 | OpenBSD `nc` does not shut its sending side down at the end of its input without `-N`, so the server keeps the connection and `nc` does not end |
| `gatotkaca-web-tus disk::tests::removed::a_lost_upload_is_not_removed_while_the_disk_with_its_data_is_not_mounted` | 2 of 3; 40 of 40 alone | Linux's file times are coarse: two files written one after the other had the same time in 199 of 200 tries. `Disk::has_older_data` takes data with a time `<=` that of the record for data that was there before |

### The names on Linux and macOS

`gatotkaca-web.linux.names` (1171 normal, 24 long; 49 of the normal ones are documentation tests) has no name that `gatotkaca-web.darwin.names`
does not have. In the list of macOS only, and for no `cfg` of `gatotkaca-web`: the three tests above (R80).

## The Windows machine, 2026-12-27

`DESKTOP-590KGLM`: Windows 11 Home 10.0.26300, AMD Ryzen 5 7520U, 4 cores and 8 logical processors, 14 GB. Rust 1.100.1 for
`x86_64-pc-windows-msvc`, the pinned toolchain, since the machine has the Visual Studio Build Tools 2026 (MSVC 14.52, Windows SDK 10.0.26100)
from that day on (R60). `just verify` does not run there: its scripts are for unix.

Tested on 2026-12-27 at commit `3cd8c3c`, the Windows work with `main` (`68ccac7`) merged in. `cargo test --workspace --all-features`
passed ten times in a row, 202 tests each time, none ignored; 10.6 to 12.4 s a run with everything built. `gatotkaca-snap-io/tests/signals/windows.rs`
alone passed twenty times in a row, and clippy passes for all targets with `-D warnings`.

| Test binary | Tests |
|---|---|
| `adaptif-gatotkaca-snap`, unit tests | 34 |
| `tests/runtime` | 94 |
| `gatotkaca-snap-contracts/tests/spawn.rs` | 2 |
| `gatotkaca-snap-io/tests/reactor` | 21 |
| `gatotkaca-snap-io/tests/signals/unix.rs`, unix only | 0 |
| `gatotkaca-snap-io/tests/signals/windows.rs` | 1 |
| `gatotkaca-snap-task/tests/task.rs` | 26 |
| `tokio-shim`, unit tests | 11 |
| `tokio-shim/tests/shim.rs` | 12 |
| `adaptif-gatotkaca-snap`, doc test | 1 |

Before the merge (`764853d`) it was 201: `generic_code_spawns_through_the_contract` of `tests/runtime` is new, and none is gone.

What does not run on Windows: the tests under `cfg(unix)` (all of `gatotkaca-snap-io/tests/signals/unix.rs` and `gatotkaca-snap-io/tests/reactor/readiness.rs`, those of
Unix sockets, `reuse_port`, the hangup signal and a socket registered twice, and the shim's test of a datagram socket's readiness), the
bash suites, and the suites of `gatotkaca-web`.

## `mio` against `polling`, 2026-12-29

The machine and the profile of "Benchmark on Linux", snap alone: `43fb472`, on `polling` and `rustix`, against the same tree on `mio` and `libc`
(`docs/QA.md`, R92 to R94). The median of 5 processes, with the least and the most in brackets. The two were measured in separate runs, with the
desktop's programs open.

| | `polling` | `mio` |
|---|---|---|
| TCP round trip, 1 connection, 1 thread, median, µs | 15.5 (15.5–15.5) | 14.2 (14.2–14.3) |
| TCP round trip, 1 connection, 12 threads, median, µs | 15.6 (15.6–15.8) | 14.4 (14.4–14.4) |
| time per round trip, 64 connections together, 1 thread, µs | 14.9 (14.1–16.2) | 14.1 (14.0–14.5) |
| time per round trip, 64 connections together, 12 threads, µs | 6.11 (4.83–9.08) | 5.30 (5.11–5.94) |
| 10,000 timers, 1 thread: late by, median, µs | 6.66 (6.59–6.68) | 564 (560–567) |
| 10,000 timers, 12 threads: late by, median, µs | 8.67 (7.70–18.0) | 576 (567–584) |
| 10,000 timers, 1 thread: late by, 99th percentile, µs | 17.3 (14.7–22.6) | 1141 (1118–1240) |
| a timer while another task computes, 12 threads: late by, median, µs | 74.7 (53.2–108) | 298 (286–326) |

One connection is faster beyond the spread; with 64 the difference is within it. Timers are later, as decided (R93). The figures for timers and for
crates in the sections above are those of `polling`. The build times since are in "Build times on Linux, 2026-12-29".

## The timer wheel against a map (2026-12-29)

Of the wheel that was in the crate `gk-snap-timer` until 2026-12-31. `docs/NOTES.md` of `adaptif-gatotkaca-timers` compares it with the present one.

One thread, Linux, release, the best of 7 rounds of a million. "Map": a `Mutex<BTreeMap<(Instant, u64), Waker>>`, as in `io`.

| Other timers | Wheel: set and drop | Map: set and drop | Wheel: reset and disarm |
|---|---|---|---|
| 0 | 46 ns | 39 ns | 21 ns |
| 1000 | 44 ns | 76 ns | 21 ns |
| 100000 | 44 ns | 100 ns | 21 ns |

## Local and global timers against the map in the reactor (2026-12-29)

`web-tests/bench`, Linux, 6 rounds, medians. Before: commit d584834.

| | 1 worker, before | after | 12 workers, before | after |
|---|---|---|---|---|
| a timeout that does not fire, ns (local) | 137 | 125 | 135 | 125 |
| 10,000 sleeps: late by, median, µs (global) | 565 | 1165 | 573 | 1177 |
| the same, 99th percentile, µs | 1143 | 2105 | 1552 | 2123 |
| a sleep while another task computes: late by, median, µs | 17330 | 18210 | 337 | 1258 |
| TCP round trip, 1 connection, median, µs | 14.2 | 14.2 | 14.3 | 14.4 |

The added millisecond is the wheel's: it rounds a deadline up to its tick, and epoll then rounds the wait up again.

## The timers of `adaptif-gatotkaca-timers` against the wheel that was here (2026-12-31)

`web-tests/bench`, Linux, release, 9 rounds in turns, medians. Before: commit d62dbff. After: 6f40e5c.

| | 1 worker, before | after | 12 workers, before | after |
|---|---|---|---|---|
| a timeout that does not fire, ns (local) | 126 | 133 | 125 | 133 |
| 10,000 sleeps: late by, median, µs (global) | 1115 | 1122 | 1110 | 1115 |
| the same, 99th percentile, µs | 2094 | 2085 | 2084 | 2102 |
| a sleep while another task computes: late by, median, µs | 18170 | 18180 | 1239 | 1245 |
| TCP round trip, 1 connection, median, µs | 14.2 | 14.2 | 14.3 | 14.4 |

## A timer that starts in the right wheel (2026-12-31)

`web-tests/bench`, Linux, release, 7 rounds in turns, medians, ns. Release: d62dbff, the wheel that was here. Before: 73f895f. First: a local timer is made in the
wheel of its thread and no longer moved there from the global one. Both: and `GlobalTimer` is one `Arc` instead of two.

| Workers | | release | before | first | both | tokio |
|---|---|---|---|---|---|---|
| 1 | `timeout`: a sleep dropped before its time (global) | 123 | 137 | 138 | 128 | 113 |
| 1 | `limit`: a timeout that does not fire (local) | 146 | 152 | 149 | 140 | 117 |
| 12 | `timeout` | 124 | 136 | 137 | 130 | 123 |
| 12 | `limit` | 147 | 152 | 149 | 141 | 121 |
| 12 | `limits`: 64 tasks at it, the time of all together | 89 | 66 | 42 | 38 | 519 |

What costs is a count that all threads change: six changes for each timeout before, two now. The case `timeout` is a `sleep`, so a global timer; tables of before this
call it a timeout, and some "(local)".

## Buffers that are not zeroed (2026-12-29)

The interface's calls before and after R98, on the Linux machine, release profile, one task on a pool runtime that sends to itself. ns for each
round trip or read, the median of three processes, each the median of nine rounds. Differences under some 15 % are within what two runs differ.

| | before | after |
|---|---|---|
| TCP, 64 bytes into a `Vec` with room for 256 | 9743 | 9459 |
| the same, 64 KiB | 11817 | 9981 |
| the same, 1 MiB | 24836 | 9774 |
| UDP, `send_bytes_to` of 60,000 bytes, `recv_from` into 64 KiB | 13717 | 11773 |
| `read_bytes_at` of 1 MiB | 106288 | 78417 |
| `read_bytes_at` of 64 KiB, 100 bytes before the end | 23822 | 12510 |
| shim: 64 bytes into a new `ReadBuf` of 400 KiB, never written | 15063 | 9988 |

The same cases against the others, `run.py speed 4 read-16k read-1m read-new-400k file-1m file-end` in `web-tests/bench/`, on the machine of
"Benchmark on Linux", 12 workers, tokio 1.55.0, smol 2.0.2. The median of 4 processes, with the least and the most in brackets. The second of
two runs, which gave the same order. Two processes of another project kept two of the 12 threads busy all the time.

| | snap | tokio | smol |
|---|---|---|---|
| send and read 64 bytes, a buffer of 16 KiB used again, ns | 9668 (9164–9858) | 10110 (9913–10815) | 8667 (8582–11643) |
| the same, 1 MiB | 9638 (9210–9811) | 10294 (10120–10457) | 8724 (8580–9185) |
| the same, a new buffer of 400 KiB each time | 9801 (9629–9889) | 10113 (9900–11444) | 15463 (15242–15582) |
| read 1 MiB of a file, µs | 75.4 (74.7–84.5) | 176 (151–202) | 538 (473–584) |
| read 64 KiB of a file, 100 bytes before its end, µs | 11.5 (11.0–12.9) | 37.4 (35.7–56.3) | 50.3 (49.3–71.1) |

Snap reads at an offset in one call on the blocking pool. The files of tokio and smol have no such call: they seek first, and copy through a buffer
of their own. smol cannot read into memory that is not initialized, so a new buffer is zeroed.

## Build times on Linux, 2026-12-29

`run.py build 3` in `web-tests/bench/`, with the Justfile's RUSTFLAGS (mold 2.30.0), on the machine of "Benchmark on Linux", Rust 1.100.1. Snap at
`6184ef6`: `mio` in the place of `polling` and `rustix`, `adaptif-gatotkaca-threadpool` 0.5.0. tokio 1.55.0, smol 2.0.2. The median of 3 builds of
a program that spawns one task, with the least and the most in brackets. Load before the run: 0.60.

| | snap | tokio | smol |
|---|---|---|---|
| crates it depends on | 13 | 8 | 33 |
| clean debug build, s | 2.63 (2.56–2.75) | 4.34 (4.34–4.50) | 4.31 (4.18–4.33) |
| debug build after a change to the program, s | 0.21 (0.20–0.21) | 0.21 (0.21–0.24) | 0.22 (0.22–0.22) |
| clean release build, s | 3.09 (3.09–3.10) | 5.84 (5.82–5.99) | 5.42 (5.42–5.46) |
| clean debug build, sccache emptied before, s | 3.05 (3.05–3.09) | 5.37 (5.35–5.52) | 5.37 (5.34–5.54) |
| clean debug build, everything in sccache, s | 1.85 (1.85–1.89) | 0.64 (0.63–0.64) | 0.64 (0.62–0.66) |

On 2026-12-27 snap took 4.23 s in debug and 5.00 s in release, while tokio and smol took about what they take here. With everything in sccache
snap is still the slowest: its crates are local paths here, which sccache does not keep.

## Sockets in the shape of std's (2026-12-29)

The Linux machine, 12 workers. `base` is commit `249ab21`, the two in turns, medians with the least and the most. Lower is better.

| | base | now |
|---|---|---|
| send and read 64 bytes, a buffer of 16 KiB, µs (7 rounds) | 9.87 (9.46–12.0) | 9.91 (8.91–10.2) |
| the same, 1 MiB (7) | 9.41 (8.92–9.77) | 9.45 (9.30–10.4) |
| TCP round trip, 1 connection, median, µs (7) | 14.5 (14.4–14.5) | 14.4 (14.3–14.4) |
| time per round trip, 64 connections together, µs (7) | 6.74 (5.10–10.0) | 6.29 (5.77–7.50) |
| connect, accept and close, µs (25, in a network of its own) | 52.1 (49.4–56.6) | 49.4 (46.3–54.3) |

No difference is outside the spread. That to connect was the same in an earlier run (54.0 and 51.2). tokio needs 50.0 (47.3–56.0) for it. By strace, on one worker, 2100 connections took
4200 fewer `ioctl`, 2318 fewer `epoll_ctl` and 3070 fewer `epoll_wait`, and 2100 `getpeername` in the place of as many `getsockopt`.

The calls beside each other in one task, sending 64 bytes and reading them, the medians of two runs in ns: `poll_write` and `poll_read` of the interface 9293 and 9326,
`write_all` and `read` 9631 and 9204, std's own calls on the same non-blocking sockets 9681 and 9332. So the shape costs nothing that shows beside the system calls.
