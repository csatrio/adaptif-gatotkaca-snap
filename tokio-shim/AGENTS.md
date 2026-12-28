# tokio-shim

The package `tokio` of this repository: the part of tokio's API that `gatotkaca-web`, `reqwest` and their dependencies need, on snap. The root
`AGENTS.md` applies; this adds to it.

## Never test the real tokio by accident

- **The shim replaces tokio only through `[patch.crates-io]`, and a patch that is not used is just a warning of cargo's.** The build then
  takes the real tokio, and every test passes without having run on snap.
- **It happens by default.** The lock file of `gatotkaca-web` pins the real `tokio`, and cargo keeps to a lock file before a patch. So
  `scripts/test_web.sh` first resolves that one package again, in its exported copy: `cargo update tokio`, with the patch.
- **The guard `scripts/only_the_shim.sh` stays.** It fails the run if the resolved `tokio` is not `+snap`, or if one from the registry is
  there too. Do not remove it, weaken it or go round it: run those tests with `just test-web`, `just test-web-some`, `just test-tokio` and `just test-reqwest`, never with a
  `cargo test` of your own.
- Any other workspace that is to use the shim needs the same two steps: resolve `tokio` again, then run the guard. One
  outside this repository patches `adaptif-gatotkaca-snap` to the same source too (`docs/QA.md`, R91).
- Keep the version `<version of tokio>+snap.<n>`: the guard looks for the suffix. It must satisfy every requirement on `tokio` in the tree, or
  cargo drops the patch. So it does when a crate asks for a feature that the shim lacks.
- The real tokio has two places, each with a target directory of its own: the baseline to compare with (`just web-baseline`, in a copy) and
  the benchmark (`just bench`, `web-tests/bench/`, which has no patch). No test runs there.

## Rules

- **Only what the target needs** (rule 11). A missing item is an error of the compiler, which is wanted: add it when `gatotkaca-web` or `reqwest` asks for it.
  Never add an item that compiles and does nothing or something else; a type that is only named in a signature gets no value (`LocalSet`, `NamedPipeClient`).
- **tokio's own files stay equal to tokio's**: `python3 -I tokio-shim/scripts/vendor.py check`. A file that must differ goes into `PATCHED` there,
  with a `snap:` comment at each change. They are not formatted: `#[rustfmt::skip]` at their `mod`.
- **Unsafe code only in those files**, and in the one test of `tests/shim.rs` that opens a socket without connecting it. Every module
  written here has `#![forbid(unsafe_code)]`.
- Names, signatures and promises are tokio's. Sockets behave as snap's, which follow smol (rules 12 and 13).
- No waker is called and no value of the caller's is dropped under a lock (`sync/`).
- Snap never depends on this crate.
