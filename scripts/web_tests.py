#!/usr/bin/env python3
"""Runs the tests of gatotkaca-web and compares them by name with those that pass on the real tokio. Called by scripts/test_web.sh.

    web_tests.py compare|direct|record normal|long <times> <commit> <names file> <log directory> [arguments of cargo]

In the root of the exported copy. `normal` is what `cargo test` runs, `long` the tests marked `#[ignore]`, in release mode. `record` writes the
names to the file instead of comparing. A run fails if a test fails, if one of the list did not run, or if one ran that is not in the list.
`direct` compares the test binary of `gatotkaca-web-tests` alone, the only one with an engine; its documentation tests have none.

The test binaries are started side by side, in two groups: first those that contain tokio, on a machine that does nothing else, then the
others. The second group cannot depend on the runtime; its long tests take minutes, so with <times> they run only the first time.

The tests of LEFT_OUT are in no list and in no comparison of their system, whether they pass or fail, and every run says so.
"""
import json
import os
import pathlib
import re
import signal
import subprocess
import sys
import time

# Seconds for one test binary. Only a hang takes it.
LIMIT = {"normal": 300, "long": 1200}
SELECT = {"normal": ["--workspace"], "long": ["--release", "--lib", "-p", "gatotkaca-web-tests", "-p", "gatotkaca-web-tus"]}
DIRECT = "gatotkaca-web-tests"
# By `sys.platform`, the exact name of each test that is left out there, with its reason. No patterns. The operator's decision: docs/QA.md, R80.
LEFT_OUT = {
    "linux": {
        "gatotkaca-web-tests http12_socket::clients::curl_is_answered_whatever_it_asks": "curl 8.5.0 stops a 1 MB header at 131072 bytes",
        "gatotkaca-web-tests http12_socket::clients::nc_gets_a_whole_response_after_its_last_line": "OpenBSD nc does not half-close without -N",
        "gatotkaca-web-tus disk::tests::removed::a_lost_upload_is_not_removed_while_the_disk_with_its_data_is_not_mounted": (
            "flaky: file times are coarse; it looks like a bug of gatotkaca-web"
        ),
    },
}.get(sys.platform, {})


def cargo(*arguments):
    return subprocess.run(["cargo", *arguments], check=True, stdout=subprocess.PIPE, text=True).stdout


def with_tokio(patch):
    """The packages whose build contains tokio."""
    metadata = json.loads(cargo("metadata", "-q", *patch, "--format-version", "1"))
    names = {package["id"]: package["name"] for package in metadata["packages"]}
    needs = {node["id"]: node["dependencies"] for node in metadata["resolve"]["nodes"]}

    def reaches(start):
        seen, left = set(), [start]
        while left:
            package = left.pop()
            if names[package] == "tokio":
                return True
            if package not in seen:
                seen.add(package)
                left.extend(needs[package])
        return False

    return {names[package] for package in metadata["workspace_members"] if reaches(package)}


def binaries(select, patch):
    """Builds the test binaries: (package, folder of the package, executable)."""
    found = []
    for line in cargo("test", "-q", *patch, *select, "--no-run", "--message-format=json-render-diagnostics").splitlines():
        message = json.loads(line)
        if message.get("executable") and message["profile"]["test"]:
            folder = os.path.dirname(message["manifest_path"])
            found.append((message["target"]["name"].replace("_", "-"), folder, message["executable"]))
    return sorted(found)


class Running:
    """A test binary, or the documentation tests if there is no executable. In a process group of its own, so that all of it can be ended."""

    def __init__(self, name, command, folder, environment, logs):
        self.name, self.names, self.output = name, logs / f"{name}.names", logs / f"{name}.log"
        self.names.unlink(missing_ok=True)
        self.documentation = command is None
        if self.documentation:
            command = DOCUMENTATION
        else:
            command = [*command, "--logfile", str(self.names)]
        self.start, self.seconds = time.monotonic(), 0
        with open(self.output, "wb") as output:
            self.process = subprocess.Popen(
                command, cwd=folder, env=environment, stdin=subprocess.DEVNULL, stdout=output, stderr=subprocess.STDOUT, start_new_session=True
            )

    def end(self, limit):
        """What each test came to, by name, and what is wrong with the run as a whole."""
        wrong = None
        try:
            code = self.process.wait(max(0.1, self.start + limit - time.monotonic()))
        except subprocess.TimeoutExpired:
            os.killpg(self.process.pid, signal.SIGKILL)
            self.process.wait()
            wrong = f"{self.name} hangs: ended after {limit} s"
        self.seconds = time.monotonic() - self.start
        results = {}
        if self.documentation:
            package = None
            for line in self.output.read_text(errors="replace").splitlines():
                if header := re.match(r"\s*Doc-tests (\w+)$", line):
                    package = header[1].replace("_", "-")
                elif test := re.match(r"test (.* - .*\(line \d+\).*?) \.\.\. (\w+)", line):
                    results[f"{package} (documentation) {test[1]}"] = test[2].lower()
        elif self.names.exists():
            for line in self.names.read_text(errors="replace").splitlines():
                # `ok <name>`, `failed <name>`, `ignored: <reason> <name>`: a name has no spaces.
                results[f"{self.name} {line.split()[-1]}"] = re.split(r"[ :]", line)[0]
        if not wrong and code != 0 and not self.only_left_out_failed(code, results):
            wrong = f"{self.name} ended with {code}"
        return results, wrong

    def only_left_out_failed(self, code, results):
        """Whether the binary ran to its end and failed for tests of LEFT_OUT alone: 101 is libtest's code, and its summary counts the failures."""
        failed = [name for name, result in results.items() if result == "failed"]
        summary = re.findall(r"^test result: FAILED\. \d+ passed; (\d+) failed;", self.output.read_text(errors="replace"), re.MULTILINE)
        return code == 101 and summary[-1:] == [str(len(failed))] and all(name in LEFT_OUT for name in failed)


def run(group, limit, logs):
    results, wrong, slowest = {}, [], []
    for running in [Running(*what, logs) for what in group]:
        some, problem = running.end(limit)
        results.update(some)
        wrong += [f"{problem}, see {running.output}"] if problem else []
        slowest.append((running.seconds, running.name))
    return results, wrong, max(slowest, default=(0, "nothing"))


def main():
    action, mode, times, commit, names, logs, *patch = sys.argv[1:]
    names, logs = pathlib.Path(names), pathlib.Path(logs)
    logs.mkdir(parents=True, exist_ok=True)
    lines = names.read_text().splitlines() if names.exists() else []
    header = f"# gatotkaca-web {commit}: the tests that pass on the real tokio (just web-baseline)"
    if action != "record" and lines[:1] != [header]:
        sys.exit(f"FAIL  {names.name} is not of gatotkaca-web {commit[:7]}: run `just web-baseline normal` and `just web-baseline long`")
    # Of another commit nothing holds any more.
    known = lines[1:] if lines[:1] == [header] else []
    known = [line for line in known if line.split(" ", 1)[1] not in LEFT_OUT]
    expected = {line.split(" ", 1)[1] for line in known if line.startswith(mode + " ")}

    select, whole = SELECT[mode], action != "direct"
    if not whole:
        select = [*(["--release"] if mode == "long" else []), "--lib", "-p", DIRECT]
        expected = {name for name in expected if name.startswith(DIRECT + " ") and "(documentation)" not in name}

    global DOCUMENTATION
    DOCUMENTATION = ["cargo", "test", *patch, "--workspace", "--doc"]
    libraries = subprocess.run(["rustc", "--print", "target-libdir"], check=True, stdout=subprocess.PIPE, text=True).stdout.strip()
    environment = dict(os.environ)
    # What `cargo test` does too: the tests of a macro crate need the shared std.
    environment["DYLD_FALLBACK_LIBRARY_PATH" if sys.platform == "darwin" else "LD_LIBRARY_PATH"] = libraries
    on_tokio = with_tokio(patch)
    groups = [[], []]
    for package, folder, executable in binaries(select, patch):
        command = [executable] + (["--ignored"] if mode == "long" else [])
        groups[package not in on_tokio].append((package, command, folder, {**environment, "CARGO_MANIFEST_DIR": folder}))
    if mode == "normal" and whole:
        groups[1].append(("documentation", None, None, dict(os.environ)))

    failed, second = 0, {}
    for number in range(1, int(times) + 1):
        start = time.monotonic()
        folder = logs / f"{mode}-{number}"
        folder.mkdir(exist_ok=True)
        results, wrong, slowest = run(groups[0], LIMIT[mode], folder)
        again = number == 1 or mode == "normal"
        if again:
            second, more, _ = run(groups[1], LIMIT[mode], folder)
            wrong += more
        results.update(second)
        passed = {name for name, result in results.items() if result == "ok" and name not in LEFT_OUT}
        wrong += [f"failed: {name}" for name, result in sorted(results.items()) if result == "failed" and name not in LEFT_OUT]
        if action != "record":
            wrong += [f"passes on tokio and did not here: {name}" for name in sorted(expected - passed) if results.get(name) != "failed"]
            wrong += [f"not in the list: {name}" for name in sorted(passed - expected)]
        total = f"{len(passed)} passed" + (f" of {len(expected)}" if action != "record" else "")
        total += "" if again or not second else f" ({len(second)} of them in run 1, they have no tokio)"
        print(f"{mode} run {number}: {total}, {time.monotonic() - start:.0f} s; of those on tokio {slowest[1]} took longest, {slowest[0]:.1f} s", flush=True)
        for name, reason in LEFT_OUT.items():
            print(f"  left out (docs/QA.md, R80): {name} [{results.get(name, 'did not run')}]: {reason}", flush=True)
        for line in wrong[:40]:
            print(f"  FAIL  {line}", flush=True)
        failed += bool(wrong)
        if action == "record" and not wrong:
            other = [line for line in known if not line.startswith(mode + " ")]
            names.write_text("\n".join([header, *sorted([*other, *(f"{mode} {name}" for name in passed)])]) + "\n")
    if failed:
        sys.exit(f"FAIL  {failed} of {times} runs")


main()
