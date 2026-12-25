# NOTES

Anything that fits none of the other documents.

## Benchmark, 2026-12-26

`just bench` on an Apple M3 (4 fast and 4 slow cores), 16 GB, macOS 15, Rust 1.100.1, release profile. Snap at phase 7, tokio 1.55.0, smol 2.0.2 with
`SMOL_THREADS` set to the same number of threads. The median of 5 processes, with the least and the most in brackets. Smaller is better
everywhere. Client and server share the runtime, over the loopback; nothing here says how it is on another system.

One thread for tasks:

| | snap | tokio | smol |
|---|---|---|---|
| spawn and await a task, ns | 151 (151–158) | 350 (348–351) | 140 (139–144) |
| poll a task that is ready again, 64 tasks, ns | 26.4 (26.3–27.7) | 221 (221–249) | 57.7 (57.1–60.4) |
| one task wakes another, 1 pair, ns | 38.8 (38.6–39.5) | 83.4 (83.3–83.8) | 70.1 (63.3–77.0) |
| one task wakes another, 64 pairs, ns | 38.4 (38.3–39.1) | 83.6 (83.5–83.8) | 74.6 (74.2–76.3) |
| TCP round trip, 1 connection, median, µs | 17.5 (17.5–17.6) | 14.1 (14.1–14.1) | 12.7 (12.6–12.7) |
| TCP round trip, 1 connection, 99th percentile, µs | 21.5 (21.0–23.5) | 17.1 (17.0–18.3) | 16.6 (16.5–18.4) |
| TCP round trip, 64 connections, 99th percentile, µs | 464 (462–486) | 376 (372–412) | 428 (423–466) |
| time per round trip, 64 connections together, µs | 6.87 (6.85–7.12) | 5.43 (5.38–5.66) | 6.24 (6.23–6.55) |
| 10,000 timers: late by, median, µs | 6.54 (6.21–6.79) | 753 (749–756) | 4.42 (4.25–4.42) |
| 10,000 timers: late by, 99th percentile, µs | 29.5 (27.9–30.9) | 1292 (1278–2765) | 23.7 (23.6–138) |
| a timeout that does not fire, ns | 201 (199–205) | 48.3 (48.2–51.9) | 105 (105–112) |
| a blocking call, there and back, µs | 2.89 (2.82–3.32) | 4.38 (4.32–4.50) | 3.61 (3.57–3.73) |

Eight:

| | snap | tokio | smol |
|---|---|---|---|
| spawn and await a task, ns | 335 (302–371) | 254 (253–254) | 525 (515–529) |
| poll a task that is ready again, 64 tasks, ns | 166 (160–169) | 49.8 (49.1–51.1) | 163 (158–165) |
| one task wakes another, 1 pair, ns | 152 (151–154) | 68.0 (67.0–69.1) | 269 (266–280) |
| one task wakes another, 64 pairs, ns | 218 (214–228) | 18.2 (17.8–18.6) | 153 (150–166) |
| TCP round trip, 1 connection, median, µs | 17.6 (17.4–17.7) | 14.1 (14.1–14.2) | 17.5 (17.4–17.5) |
| TCP round trip, 1 connection, 99th percentile, µs | 21.7 (21.5–23.2) | 17.1 (17.0–22.3) | 25.6 (24.7–26.7) |
| TCP round trip, 64 connections, 99th percentile, µs | 562 (550–570) | 432 (421–440) | 721 (699–758) |
| time per round trip, 64 connections together, µs | 6.89 (6.40–7.18) | 3.90 (3.81–3.96) | 6.14 (6.10–6.37) |
| 10,000 timers: late by, median, µs | 6.92 (6.83–7.04) | 744 (739–755) | 6.08 (6.04–6.12) |
| 10,000 timers: late by, 99th percentile, µs | 27.2 (27.0–27.4) | 1268 (1247–2363) | 24.6 (23.5–25.0) |
| a timeout that does not fire, ns | 201 (197–201) | 59.9 (59.9–60.2) | 210 (209–212) |
| a blocking call, there and back, µs | 2.91 (2.60–3.05) | 5.23 (5.21–5.28) | 5.12 (5.05–5.51) |

tokio's timers count whole milliseconds, by design.

A program that spawns one task, built without sccache. tokio with `fs`, `io-util`, `net`, `rt-multi-thread`, `signal`, `sync` and `time`, what snap
has too, without its macros:

| | snap | tokio | smol |
|---|---|---|---|
| crates it depends on | 14 | 8 | 32 |
| clean debug build, s | 2.01 (1.98–2.09) | 2.27 (2.26–2.29) | 1.95 (1.87–1.98) |
| debug build after a change to the program, s | 0.19 (0.19–0.21) | 0.19 (0.19–0.20) | 0.19 (0.19–0.19) |
| clean release build, s | 2.38 (2.35–2.41) | 3.21 (3.19–3.23) | 2.52 (2.51–2.55) |
