# Architecture

The library `adaptif-gatotkaca-snap`. It only re-exports `contracts`; no runtime is implemented. It does not yet depend on
`adaptif-gatotkaca-runtime` or `adaptif-gatotkaca-threadpool`: each is added to the workspace table
with the first code that uses it (runtime 0.6.0, thread pool 0.4.0 are current).

Build and test: `just build`, `just test`.
