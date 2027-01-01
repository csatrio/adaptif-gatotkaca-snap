# TODO

- `whoever_binds_sets_them_before` (`gatotkaca-snap-io/tests/reactor/options.rs`) failed with "Address already in use" in 1 of 122 runs of `just stress` on 2026-12-31. By reading: it binds a free
  port of IPv6, and expects the same port of IPv4 to be free, which another process may have. The test has to try again with another port.
- The baseline of `just test-web` is of `gatotkaca-web` 0c67f7e, and that repository is at 6e73007: run `just web-baseline normal` and `just web-baseline long`. Until then the recipes
  stop before they test; on 2026-12-31 they were run against a clone at 0c67f7e (`GATOTKACA_WEB`).
