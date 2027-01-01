# gatotkaca-snap-contracts

The structs and traits that the crates of [Gatotkaca Snap](https://github.com/csatrio/adaptif-gatotkaca-snap#readme) share, on the standard
library alone: no dependency of any kind.

These are snap's internal seams. The interface a program uses is `adaptif-gatotkaca-runtime`, and the blocking pool's is
`adaptif-gatotkaca-threadpool-interface`; neither is repeated here.

| Module | Holds |
|---|---|
| `config` | `RuntimeConfig`, what a runtime is built from |
| `error` | `SnapError`, the errors snap's own code makes, as constants that do not allocate |
| `socket` | `SocketOptions` and the options of TCP, UDP, Unix and IP sockets; data only |
| `task` | `Spawn` and `TaskHandle`, and `JoinError` |

Part of the workspace of `adaptif-gatotkaca-snap`; an application names the library, which re-exports this crate as `contracts`.

## License

Licensed under either of

- Apache License, Version 2.0 ([LICENSE-APACHE](LICENSE-APACHE) or <https://www.apache.org/licenses/LICENSE-2.0>)
- MIT license ([LICENSE-MIT](LICENSE-MIT) or <https://opensource.org/licenses/MIT>)

at your option.

Copyright © 2026 [PT Adaptif Sinergi Dinamis](https://adaptif.co.id/).
