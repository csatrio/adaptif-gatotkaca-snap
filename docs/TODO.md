# TODO

- Push `adaptif-gatotkaca-tokio-shim` and tag it, then name that tag instead of the path in `[workspace.dependencies]`: until then `tokio-shim` only builds
  beside a checkout of that repository, and nobody can take it from git. Waits on the user. Do not merge before.
- Run the tests on Windows, macOS and FreeBSD before a release: `io/src/options.rs`, `connect.rs` and the sockets of `src/net/` are only linted there.
- Run `just verify` on macOS: since 0.1.0 it is only linted (`just check-cross`); waits on a machine.
- Release 0.1.1, in this order: merge to `main`; tag `v0.1.1` and push both, since the `README.md` on crates.io names the tag;
  `cargo publish --workspace`, which leaves out the shim and orders the five crates itself (`gk-snap-timer` is new there).
