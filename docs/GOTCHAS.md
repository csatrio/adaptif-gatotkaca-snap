# GOTCHAS

| Symptom | Cause | The invariant that prevents it |
|---|---|---|
| A task counted by `live_tasks` although its join handle has just resolved | a caller that polls the handle can see the end before the executor removes the task from its list | the list is updated after the end is visible, never before: after a clean shutdown every task is finished |
