# contracts: architecture

Structs and traits shared by snap's crates, standard library only. The module `task` of `gatotkaca-snap-core` implements `TaskHandle`; the library implements
`Spawn` for `SnapHandle` (`src/handle.rs`).

- `config`: `RuntimeConfig`.
- `error`: `SnapError`, every error that snap's own code makes. `snap_error.rs` has the list and what each is as an `io::Error`, `errno.rs` the numbers.
- `socket`: `SocketOptions`, a list of `SocketOption`: `GeneralOption`, `IpOption`, `TcpOption`, `UdpOption`, `UnixOption`. With `Linger`, `Interface`, and
  `Refused`, the error that says which option it was. `gatotkaca-snap-core/` sets them (`ApplyOptions`).
- `task`: `Spawn`, `TaskHandle`, `JoinError`.

Each module is a directory with a file for each part.

Build and test: `just check-contracts`, `just test`.
