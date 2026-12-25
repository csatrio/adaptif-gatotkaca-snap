# Architecture

The library `adaptif-gatotkaca-snap`. It only re-exports `contracts`; no runtime is implemented. It depends on
`adaptif-gatotkaca-runtime` (the interface to implement) and `adaptif-gatotkaca-threadpool` (the blocking pool), which no
code uses yet.

The crate `task/` is the task an executor is built from: `spawn` gives a `Runnable` (one poll) and a `JoinHandle`, and a `Schedule`
receives the task whenever it is woken. Nothing uses it yet.

Build and test: `just build`, `just test`, `just miri`.
