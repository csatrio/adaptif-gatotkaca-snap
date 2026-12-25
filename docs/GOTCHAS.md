# GOTCHAS

| Symptom | Cause | The invariant that prevents it |
|---|---|---|
| A task counted by `live_tasks` although its join handle has just resolved | a caller that polls the handle can see the end before the executor removes the task from its list | the list is updated after the end is visible, never before: after a clean shutdown every task is finished |
| A signal handler of the host is gone after something listened for the signal | a process has one handler for each signal, and ours replaces it (`PARITY.md`, S1) | nothing is installed until the first `listen`, so a host that never listens keeps its own |
| A hand-written `block_on` sleeps although its waker was called: once in some hundred runs, only on a busy machine, and it looks like a lost event of the reactor | `thread::park` has one token for each thread, and std's own `RwLock` and `Once` park with it on macOS. One that waits inside the poll uses up the token of the wake-up | the waker sets a flag, and the flag is looked at right before `park`, after everything else (`src/block_on.rs`, `Executor::drain`; `a_poll_that_uses_up_the_park_token_loses_no_wake_up`) |
