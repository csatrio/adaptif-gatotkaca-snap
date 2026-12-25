# QA: decisions

| Id | Date | Decision | Why |
|---|---|---|---|
| Q1 | 2026-12-26 | Cargo workspace: the library at the root, `contracts/` beside it | contracts must stay free of dependencies, which a separate crate lets the gate check |
| Q2 | 2026-12-26 | license `MIT OR Apache-2.0`, texts as in `adaptif-gatotkaca-threadpool`, a copy in each crate folder | user decision; a published crate carries only the files of its own folder |
| R1 | 2026-12-26 | runtime and thread pool come from crates.io, not local paths | both are published, so the crate builds without sibling checkouts |
| R2 | 2026-12-26 | depend on `adaptif-gatotkaca-runtime` 0.6.0 and `adaptif-gatotkaca-threadpool` 0.4.0 with its default `pool` feature | user decision: the runtime interface and the blocking pool; `pool` is the pool itself |
