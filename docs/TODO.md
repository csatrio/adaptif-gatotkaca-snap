# TODO

- Run the tests on Windows, macOS and FreeBSD before a release: `io/src/options.rs`, `connect.rs` and the sockets of `src/net/` are only linted there.
- Run `just verify` on macOS: since 0.1.0 it is only linted (`just check-cross`); waits on a machine.
- Release 0.2.0, in this order: merge to `main`; tag `v0.2.0` and push both, since the `README.md` on crates.io names the tag; `cargo publish --workspace`, which
  leaves out the shim and orders the five crates itself (`gk-snap-timer` is new there), at once, since the shim of that tag takes snap 0.2.0 from crates.io; then
  build the examples of the `README.md` from outside, with the tag. Waits on the user.
