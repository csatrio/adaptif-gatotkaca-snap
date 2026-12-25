#!/usr/bin/env python3
"""The files of this crate that are copies of tokio's.

    python3 -I tokio-shim/scripts/vendor.py sync    # copy them again; a patched file is left alone
    python3 -I tokio-shim/scripts/vendor.py check   # fail if a copy differs from tokio's, or a patched file has no `snap:` marker

tokio's sources are those cargo unpacked for a project that uses this version, `gatotkaca-web` for one.
"""
import glob
import json
import os
import pathlib
import sys

VERSION = "1.55.0"
COMMIT = "5fb19a83dcd29e63fbd1c185c3a478607b67bd67"
HERE = pathlib.Path(__file__).resolve().parent.parent

IO = "async_buf_read async_read async_seek async_write join read_buf seek split"
IO_UTIL = """async_buf_read_ext async_read_ext async_seek_ext async_write_ext buf_reader buf_stream buf_writer chain copy
copy_bidirectional copy_buf empty fill_buf flush lines mem mod read read_buf read_exact read_int read_line read_to_end read_to_string
read_until repeat shutdown sink split take vec_with_initialized write write_all write_all_buf write_buf write_int write_vectored"""
TIME = "error instant interval timeout"
FILES = {
    **{f"src/io/{name}.rs": f"src/io/{name}.rs" for name in IO.split()},
    **{f"src/io/util/{name}.rs": f"src/io/util/{name}.rs" for name in IO_UTIL.split()},
    **{f"src/time/{name}.rs": f"src/time/{name}.rs" for name in TIME.split()},
    "LICENSE-MIT-TOKIO": "LICENSE",
}
# Changed on purpose. Every change carries a `snap:` comment.
PATCHED = set()


def upstream():
    for path in glob.glob(os.path.expanduser(f"~/.cargo/registry/src/*/tokio-{VERSION}")):
        path = pathlib.Path(path)
        commit = json.loads((path / ".cargo_vcs_info.json").read_text())["git"]["sha1"]
        if commit != COMMIT:
            sys.exit(f"FAIL  {path} is of commit {commit}, not {COMMIT}")
        return path
    sys.exit(f"FAIL  no sources of tokio {VERSION} here: run `cargo fetch` in gatotkaca-web")


def sync():
    source = upstream()
    for ours, theirs in FILES.items():
        if ours not in PATCHED:
            (HERE / ours).parent.mkdir(parents=True, exist_ok=True)
            (HERE / ours).write_bytes((source / theirs).read_bytes())


def check():
    source, bad = upstream(), []
    for ours, theirs in FILES.items():
        same = (HERE / ours).read_bytes() == (source / theirs).read_bytes()
        if ours in PATCHED:
            if same or b"snap:" not in (HERE / ours).read_bytes():
                bad.append(f"{ours}: listed as patched, but the same as tokio's or without a `snap:` marker")
        elif not same:
            bad.append(f"{ours}: differs from tokio's {theirs}")
    for line in bad:
        print("FAIL ", line)
    sys.exit(bool(bad))


commands = {"sync": sync, "check": check}
if len(sys.argv) != 2 or sys.argv[1] not in commands:
    sys.exit(__doc__)
commands[sys.argv[1]]()
