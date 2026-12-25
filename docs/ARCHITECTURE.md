# Architecture

The library `adaptif-gatotkaca-snap`. It only re-exports `contracts`; no runtime is implemented. It depends on
`adaptif-gatotkaca-runtime` (the interface to implement) and `adaptif-gatotkaca-threadpool` (the blocking pool), which no
code uses yet.

Build and test: `just build`, `just test`.
