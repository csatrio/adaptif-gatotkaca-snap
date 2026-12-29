# contracts: decisions

| Id | Date | Decision | Why |
|---|---|---|---|
| C1 | 2026-12-26 | only configuration and task spawning to start with | the runtime and thread pool crates already define the outward interfaces; other seams are added when a crate needs them |
| C2 | 2026-12-26 | `JoinError` is a struct that keeps the panic's payload | the tokio shim needs it (`JoinError::into_panic`), and nothing used the enum yet |
| C3 | 2026-12-29 | a task that got no thread is a cancelled one, with the reason in `JoinError::refusal` | it never ran, and whoever asked `is_cancelled` before still gets the same answer. The error is in an `Arc`, since one refusal may end several tasks |
| C4 | 2026-12-29 | `socket::SocketOptions` has the options of `adaptif-gatotkaca-iouring` (its Q53), with the same names and meaning; each module is a directory with a file for each part (its Q52) | user decision: "make their socket options available on contracts crate. group contracts crate by module, and the socket module options too, exclude io uring specific feature". Both engines are to have nearly the same interface |
| C5 | 2026-12-29 | here an option is data, an enum for each kind of socket. There the contracts hold the numbers of Linux and call `setsockopt` | the porter's, by two rules of this crate and one of the repository: no behaviour, no dependency, no unsafe code outside of the crates made for it. Snap also runs on macOS, FreeBSD and Windows, whose numbers and structs `libc` and `windows-sys` have, and `io` depends on both already. The price is one name to import: `ApplyOptions`, for `options.apply(&socket)` |
