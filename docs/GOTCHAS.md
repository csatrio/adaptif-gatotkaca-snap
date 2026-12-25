# GOTCHAS

| Symptom | Cause | The invariant that prevents it |
|---|---|---|
| A task counted by `live_tasks` although its join handle has just resolved | a caller that polls the handle can see the end before the executor removes the task from its list | the list is updated after the end is visible, never before: after a clean shutdown every task is finished |
| A signal handler of the host is gone after something listened for the signal | a process has one handler for each signal, and ours replaces it (`PARITY.md`, S1) | nothing is installed until the first `listen`, so a host that never listens keeps its own |
