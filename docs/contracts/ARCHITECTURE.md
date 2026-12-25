# contracts: architecture

Structs and traits shared by snap's crates, standard library only. Nothing implements them yet outside the tests.

- `config`: `RuntimeConfig`.
- `task`: `Spawn`, `TaskHandle`, `JoinError`.

Build and test: `just check-contracts`, `just test`.
