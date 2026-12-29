# contracts: decisions

| Id | Date | Decision | Why |
|---|---|---|---|
| C1 | 2026-12-26 | only configuration and task spawning to start with | the runtime and thread pool crates already define the outward interfaces; other seams are added when a crate needs them |
| C2 | 2026-12-26 | `JoinError` is a struct that keeps the panic's payload | the tokio shim needs it (`JoinError::into_panic`), and nothing used the enum yet |
| C3 | 2026-12-29 | a task that got no thread is a cancelled one, with the reason in `JoinError::refusal` | it never ran, and whoever asked `is_cancelled` before still gets the same answer. The error is in an `Arc`, since one refusal may end several tasks |
