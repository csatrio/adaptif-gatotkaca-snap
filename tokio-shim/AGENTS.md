# tokio-shim

The package `tokio` of this repository: snap as the runtime under `adaptif-gatotkaca-tokio-shim`, the part of tokio's API that `gatotkaca-web`,
`reqwest` and their dependencies need. That crate is `core/` of `~/rust-dev/adaptif-gatotkaca-tokio-shim` (`docs/QA.md`, R104). The root `AGENTS.md`
applies; this adds to it.

## Never test the real tokio by accident

- **The shim replaces tokio only through `[patch.crates-io]`, and a patch that is not used is just a warning of cargo's.** The build then
  takes the real tokio, and every test passes without having run on snap.
- **It happens by default.** The lock file of `gatotkaca-web` pins the real `tokio`, and cargo keeps to a lock file before a patch. So
  `scripts/test_web.sh` first resolves that one package again, in its exported copy: `cargo update tokio`, with the patch.
- **The guard `scripts/only_the_shim.sh` stays.** It fails the run if the resolved `tokio` is not `+snap`, or if one from the registry is
  there too. Do not remove it, weaken it or go round it: run those tests with `just test-web`, `just test-web-some`, `just test-tokio`, `just test-reqwest` and `just test-salvo`, never with a
  `cargo test` of your own.
- Any other workspace that is to use the shim needs the same two steps: resolve `tokio` again, then run the guard. One that
  is to use the snap of this folder, and not the one on crates.io, patches `adaptif-gatotkaca-snap` and `-io` too (`docs/QA.md`, R105).
- Keep the version `<version of tokio>+snap.<n>`: the guard looks for the suffix. It must satisfy every requirement on `tokio` in the tree, or
  cargo drops the patch. So it does when a crate asks for a feature that the shim lacks.
- The real tokio has two places, each with a target directory of its own: the baseline to compare with (`just web-baseline`, in a copy) and
  the benchmark (`just bench`, `web-tests/bench/`, which has no patch). No test runs there.

## Rules

- **Here is only what snap does**: the traits of `backend`, each method a call of snap's. What is the same on any runtime belongs into the other
  repository, which has its own rules and gate (`just verify` there). A change there is tested here before it is tagged: name
  its folder by `path` in `[workspace.dependencies]` for that time, and in `web-tests/salvo/Cargo.toml` those of `tokio-util` and `tokio-rustls`; run the
  recipes above, then name the new tag in both.
- **Only what the target needs** (rule 11). A missing item is an error of the compiler, which is wanted: add it there when `gatotkaca-web` or `reqwest`
  or `salvo` asks for it. Never add an item that compiles and does nothing or something else.
- **A missing method can also compile, and call itself** (`docs/GOTCHAS.md`): `just test-salvo` looks for that.
- **No unsafe code**, but in the one test of `tests/shim.rs` that opens a socket without connecting it. `tokio!` exports the names of the budget, which counts as
  unsafe; so the crate denies it and every module written here forbids it.
- Names, signatures and promises are tokio's. Sockets behave as snap's, which follow smol (rules 12 and 13).
- Snap never depends on this crate, and names nothing of tokio.
