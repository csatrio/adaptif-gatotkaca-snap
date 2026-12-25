# contracts: decisions

| Id | Date | Decision | Why |
|---|---|---|---|
| C1 | 2026-12-26 | only configuration and task spawning to start with | the runtime and thread pool crates already define the outward interfaces; other seams are added when a crate needs them |
| C2 | 2026-12-26 | `JoinError` is a struct that keeps the panic's payload | the tokio shim needs it (`JoinError::into_panic`), and nothing used the enum yet |
