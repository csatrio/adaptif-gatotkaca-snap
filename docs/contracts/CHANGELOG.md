# contracts: changelog

## Changes

### 0.4.0, 2027-01-01
- Renamed from `adaptif-gatotkaca-snap-contracts` to `gatotkaca-snap-contracts` (`docs/QA.md`, R115). No change to the code.

### 0.3.0, 2027-01-01
- No change; released with the other crates.

### 0.2.2, 2026-12-30
- The package no longer carries `tests/`. No change to the code.

### 0.2.1, 2026-12-30
- No change; released with the other crates.

### 0.2.0, 2026-12-30
- Added: the module `error`, with `SnapError`: errors that turn into an `io::Error` without allocating.
- Added: the module `socket`, with `SocketOptions` for TCP, UDP and Unix sockets.
- Changed: each module is a directory. The public paths are as before.
- Added: `JoinError::refused` and `refusal`, for a task that no thread could be started for. `is_cancelled` is true for it, as before.

### 0.1.1, 2026-12-27
- Confirmed: `Spawn` and `TaskHandle` hold against snap's executor; `SnapHandle` implements `Spawn`.

### 0.1.0, 2026-12-26
- Added: the crate skeleton.
- Changed: `JoinError` keeps the panic's payload.

## Retired decisions

None yet.
