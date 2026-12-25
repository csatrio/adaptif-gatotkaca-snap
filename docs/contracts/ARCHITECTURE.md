# contracts: architecture

Structs and traits shared by snap's crates, standard library only. `task/` implements `TaskHandle`.

- `config`: `RuntimeConfig`.
- `task`: `Spawn`, `TaskHandle`, `JoinError`.

Build and test: `just check-contracts`, `just test`.
