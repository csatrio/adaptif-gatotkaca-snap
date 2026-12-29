# TODO

- Before the branch `tokio-macros` is merged: name the tag of `adaptif-gatotkaca-tokio-shim` that has the macros in `Cargo.toml`, instead of its folder, and
  run the recipes of the shim again. Waits on: that tag.
- Run the tests on Windows, macOS and FreeBSD before a release: `io/src/options.rs`, `connect.rs` and the sockets of `src/net/` are only linted there.
- Run `just verify` on macOS: since 0.1.0 it is only linted (`just check-cross`); waits on a machine.
- Release 0.1.1, in this order: merge to `main`; tag `v0.1.1` and push both, since the `README.md` on crates.io names the tag;
  `cargo publish --workspace`, which leaves out the shim and orders the five crates itself (`gk-snap-timer` is new there).
