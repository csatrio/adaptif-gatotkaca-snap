#!/usr/bin/env python3
"""Compares snap with the real tokio and smol: `just bench`. About seven minutes; let the machine do nothing else meanwhile.

    run.py speed [rounds [case...]]
    run.py build [rounds]

`speed`: every case of src/main.rs, or those that are named, each time in a new process, the runtimes in turn. `build`: how long cargo takes for a small program on
each, without sccache, then with one of our own whose cache is emptied first, then with that cache full. Both print the median of the rounds
and, in brackets, the least and the most.
"""
import os
import pathlib
import shutil
import statistics
import subprocess
import sys
import time

HERE = pathlib.Path(__file__).resolve().parent
ROOT = HERE.parent.parent
TARGET = ROOT / "target" / "bench"
RUNTIMES = ["snap", "tokio", "smol"]
WORKERS = [1, os.cpu_count()]
# The names of the metrics of each case, in the order they are printed.
CASES = {
    "spawn": ["spawn and await a task, ns"],
    "yield": ["poll a task that is ready again, 64 tasks, ns"],
    "wake-1": ["one task wakes another, 1 pair, ns"],
    "wake-64": ["one task wakes another, 64 pairs, ns"],
    "tcp-1": ["TCP round trip, 1 connection, median, µs", "TCP round trip, 1 connection, 99th percentile, µs"],
    "tcp-64": ["TCP round trip, 64 connections, 99th percentile, µs", "time per round trip, 64 connections together, µs"],
    "tcp-busy": ["TCP round trip while a task of another connection computes, median, µs", "the same, 99th percentile, µs"],
    "timer-busy": ["a timer while another task computes: late by, median, µs", "the same, 95th percentile, µs"],
    "timers": ["10,000 timers: late by, median, µs", "10,000 timers: late by, 99th percentile, µs"],
    "timeout": ["a sleep dropped before its time, ns"],
    "limit": ["a timeout that does not fire, ns"],
    "limits": ["a timeout that does not fire, 64 tasks at it, ns"],
    "blocking": ["a blocking call, there and back, µs"],
    "read-16k": ["send and read 64 bytes, a buffer of 16 KiB used again, ns"],
    "read-1m": ["send and read 64 bytes, a buffer of 1 MiB used again, ns"],
    "read-new-400k": ["send and read 64 bytes, a new buffer of 400 KiB each time, ns"],
    "connect": ["connect, accept and close, µs"],
    "file-1m": ["read 1 MiB of a file, µs"],
    "file-end": ["read 64 KiB of a file, 100 bytes before its end, µs"],
}


def table(title, rows):
    print(f"\n{title}\n\n| | " + " | ".join(RUNTIMES) + " |\n|---|" + "---|" * len(RUNTIMES))
    for name, samples in rows:
        cells = []
        for runtime in RUNTIMES:
            values = samples[runtime]
            cells.append(f"{number(statistics.median(values))} ({number(min(values))}–{number(max(values))})")
        print(f"| {name} | " + " | ".join(cells) + " |")


def number(value):
    return f"{value:.0f}" if value >= 100 else f"{value:.1f}" if value >= 10 else f"{value:.2f}"


def speed(rounds, *names):
    cases = {name: CASES[name] for name in names or CASES}
    command = ["cargo", "build", "-q", "--release", "--manifest-path", str(HERE / "Cargo.toml"), "--target-dir", str(TARGET)]
    subprocess.run(command, check=True)
    results = {}
    for turn in range(rounds):
        for workers in WORKERS:
            for case, metrics in cases.items():
                # Another one is first in each round.
                for runtime in RUNTIMES[turn % 3 :] + RUNTIMES[: turn % 3]:
                    environment = {**os.environ, "SMOL_THREADS": str(workers)}
                    run = [str(TARGET / "release" / "snap-bench"), runtime, str(workers), case]
                    output = subprocess.run(run, env=environment, check=True, stdout=subprocess.PIPE, text=True, timeout=60).stdout
                    for metric, value in zip(metrics, output.split(), strict=True):
                        results.setdefault((workers, metric), {}).setdefault(runtime, []).append(float(value))
    for workers in WORKERS:
        table(f"{workers} worker(s), {rounds} rounds", [(name, samples) for (of, name), samples in results.items() if of == workers])


# The parts of tokio that snap has too.
DEPENDENCIES = {
    "snap": f'adaptif-gatotkaca-snap = {{ path = "{ROOT}" }}',
    "tokio": 'tokio = { version = "=1.55.0", features = ["fs", "io-util", "net", "rt-multi-thread", "signal", "sync", "time"] }',
    "smol": 'smol = "=2.0.2"',
}
PROGRAM = {
    "snap": "let runtime = adaptif_gatotkaca_snap::SnapRuntime::new(&Default::default()).unwrap();\n"
    "    println!(\"{}\", runtime.block_on(runtime.handle().spawn(async { 42 })).unwrap());",
    "tokio": "let runtime = tokio::runtime::Runtime::new().unwrap();\n"
    "    println!(\"{}\", runtime.block_on(runtime.spawn(async { 42 })).unwrap());",
    "smol": 'println!("{}", smol::block_on(smol::spawn(async { 42 })));',
}


def build(rounds):
    # An empty wrapper is none, whatever the configuration of cargo says.
    environment = {**os.environ, "RUSTC_WRAPPER": "", "CARGO_TARGET_DIR": ""}
    del environment["CARGO_TARGET_DIR"]
    folders, crates = {}, {}
    for runtime in RUNTIMES:
        folder = folders[runtime] = TARGET / "build" / runtime
        (folder / "src").mkdir(parents=True, exist_ok=True)
        (folder / "Cargo.toml").write_text(
            f'[workspace]\n[package]\nname = "on-{runtime}"\nversion = "0.0.0"\nedition = "2024"\n[dependencies]\n{DEPENDENCIES[runtime]}\n'
        )
        (folder / "src" / "main.rs").write_text(f"fn main() {{\n    {PROGRAM[runtime]}\n}}\n")
        shutil.copy(ROOT / "rust-toolchain.toml", folder)
        # Downloads, so that no build does.
        subprocess.run(["cargo", "fetch", "-q"], cwd=folder, env=environment, check=True)
        tree = subprocess.run(["cargo", "tree", "-q", "--prefix", "none", "-e", "normal,build"], cwd=folder, env=environment, check=True, stdout=subprocess.PIPE, text=True)
        crates[runtime] = [len({line.split()[0] for line in tree.stdout.splitlines() if line.strip()}) - 1]

    def cargo(runtime, *arguments, using=environment):
        start = time.monotonic()
        subprocess.run(["cargo", "build", "-q", "--offline", *arguments], cwd=folders[runtime], env=using, check=True)
        return time.monotonic() - start

    # A server and a cache of our own: the user's cache serves other projects, and is neither used nor emptied.
    sccache = shutil.which("sccache")
    cache = TARGET / "sccache"
    cached = {**environment, "RUSTC_WRAPPER": sccache or "", "SCCACHE_DIR": str(cache), "SCCACHE_SERVER_PORT": "4327"}

    def server(action):
        subprocess.run([sccache, action], env=cached, check=False, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)

    def with_sccache(runtime, empty):
        if empty:
            server("--stop-server")
            shutil.rmtree(cache, ignore_errors=True)
            server("--start-server")
        shutil.rmtree(folders[runtime] / "target", ignore_errors=True)
        return cargo(runtime, using=cached)

    kinds = ["clean debug build, s", "debug build after a change to the program, s", "clean release build, s"]
    if sccache:
        kinds += ["clean debug build, sccache emptied before, s", "clean debug build, everything in sccache, s"]
    results = {kind: {runtime: [] for runtime in RUNTIMES} for kind in kinds}
    for turn in range(rounds):
        for runtime in RUNTIMES[turn % 3 :] + RUNTIMES[: turn % 3]:
            # Made here, nothing else is in it.
            shutil.rmtree(folders[runtime] / "target", ignore_errors=True)
            results[kinds[0]][runtime].append(cargo(runtime))
            (folders[runtime] / "src" / "main.rs").touch()
            results[kinds[1]][runtime].append(cargo(runtime))
            results[kinds[2]][runtime].append(cargo(runtime, "--release"))
            if sccache:
                results[kinds[3]][runtime].append(with_sccache(runtime, empty=True))
                results[kinds[4]][runtime].append(with_sccache(runtime, empty=False))
    if sccache:
        server("--stop-server")
    table(f"Building, {rounds} rounds", [("crates it depends on", crates), *results.items()])


what, *rest = sys.argv[1:]
rounds, *names = rest or ["5"]
{"speed": speed, "build": build}[what](int(rounds), *names)
