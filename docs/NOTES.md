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

## The Windows machine, 2026-12-27

`DESKTOP-590KGLM`: Windows 11 Home 10.0.26300, AMD Ryzen 5 7520U, 4 cores and 8 logical processors, 14 GB. Rust 1.100.1 for
`x86_64-pc-windows-msvc`, the pinned toolchain, since the machine has the Visual Studio Build Tools 2026 (MSVC 14.52, Windows SDK 10.0.26100)
from that day on (R60). `just verify` does not run there: its scripts are for unix.

`cargo test --workspace --all-features`, ten times in a row, 201 tests each time, none ignored; 12 to 16 s a run with everything built:

| Test binary | Tests |
|---|---|
| `adaptif-gatotkaca-snap`, unit tests | 34 |
| `tests/runtime` | 93 |
| `contracts/tests/spawn.rs` | 2 |
| `io/tests/reactor` | 21 |
| `io/tests/signals.rs`, unix only | 0 |
| `io/tests/signals_windows.rs` | 1 |
| `task/tests/task.rs` | 26 |
| `tokio-shim`, unit tests | 11 |
| `tokio-shim/tests/shim.rs` | 12 |
| `adaptif-gatotkaca-snap`, doc test | 1 |
