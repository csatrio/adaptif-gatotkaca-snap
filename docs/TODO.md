# TODO

- Run `just verify` on macOS: since 0.1.0 it is only linted (`just check-cross`); waits on a machine.
- Release 0.1.1, in this order: merge to `main`; tag `v0.1.1` and push both, since the `README.md` on crates.io names the tag;
  `cargo publish --workspace`, which leaves out the shim and orders the five crates itself (`gk-snap-timer` is new there).
