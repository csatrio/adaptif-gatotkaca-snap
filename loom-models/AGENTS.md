# loom-models

Scope: `loom-models/`. The root `AGENTS.md` applies as well. Run with `just loom` (models of two threads, 180 s) and `just loom full` (those of
three parties too, 1800 s). Decision: `docs/QA.md`, R117.

- **The modelled code is the shipped code.** `task/src/lib.rs` and `io/src/lib.rs` name files of `gatotkaca-snap-task/src/` and `gatotkaca-snap-io/src/` by
  `#[path]`. Never copy code of theirs here, and put no `cfg` for loom there. What differs is the module `sync`: std's types there, loom's here.
- **`io/` stands on a poller of its own** (`io/src/poller.rs`), a clock that stands still (`sync::Instant`), and stubs for signals and timers. The poller
  keeps to what `gatotkaca-snap-io/src/poller.rs` says of mio; change both together. Nothing that rests on time is modelled.
- **One model, one pair of operations that can race**, named `a_races_b`, each in a spawned thread; the model's own thread sets up, joins and
  asserts. A third party goes into a module `full`. `check(None, ..)` tries every order; a bound is for three threads.
- **A model says what every order must leave behind**, with the rig's `end`: the future dropped once, the task freed, no waker left. A lost wake-up
  shows as a deadlock.
- **A model has to be seen failing.** Change the line it guards, in the shipped file, and run it; put the file back. A model that still passes does
  not guard that line: say so, or make it stronger.
- **Loom differs from std** (`docs/GOTCHAS.md`): `SeqCst` loads and stores are weaker (`io/src/sync.rs` adds fences), an `unpark` of a thread that
  waits in `join` is a fault, a wait with a limit has none, and a switch of threads comes only at an operation on a loom type: a destructor that must
  be seen half-way calls `loom::thread::yield_now` (`Counted` in `task/src/models/rig.rs`).
- A deadlock aborts the test process: run the model alone, `just loom small <name>`, and read the first panic.
- `unwrap` is allowed here: a model may fail with it.
