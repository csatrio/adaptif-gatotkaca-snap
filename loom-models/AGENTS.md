# loom-models

Scope: `loom-models/`. The root `AGENTS.md` applies as well. Run with `just loom` (models of two threads, 180 s) and `just loom full` (those of
three parties too, 1800 s). Decisions: `docs/QA.md`, R117 and R118.

- **The modelled code is the shipped code.** `task/src/task/mod.rs`, `io/src/lib.rs` and `executor/src/lib.rs` name files of `gatotkaca-snap-core/src/task/`,
  `gatotkaca-snap-core/src/` and `src/` by `#[path]`. `core/src/lib.rs` joins the task and the reactor under the crate name `gatotkaca-snap-core` for
  `executor/`. Never copy code of theirs here, and put no `cfg` for loom there. What differs is the module that names the shared types (`sync`; in the
  library `primitives`): std's there, loom's here (`task/src/task/sync.rs`, `io/src/sync.rs`).
- **`io/` stands on a poller of its own** (`io/src/poller.rs`), a clock that stands still (`sync::Instant`), and stubs for signals and timers. The poller
  keeps to what `gatotkaca-snap-core/src/poller.rs` says of mio; change both together. Nothing that rests on time is modelled.
- **`executor/` stands on the other crates**, under the name that the shipped files know core by: its tasks are those of `task/`, and its threads
  wait in the `Parker` of `io/`, through `core/`. The thread pool is its own (`executor/src/pool.rs`): a job is a thread of loom, and no thread is kept idle. It
  keeps to what `adaptif-gatotkaca-threadpool` says of itself as far as the executor relies on it; a model that rests on a promise of the
  real pool says so. `handle.rs` there is the handle of a runtime without its sockets and files.
- **One model, one pair of operations that can race**, named `a_races_b`, each in a spawned thread; the model's own thread sets up, joins and
  asserts. A third party goes into a module `full`. `check(None, ..)` tries every order; a bound is for three threads, and for every model
  that runs a whole executor: its own threads are parties too.
- **A model says what every order must leave behind**, with the rig's `end`: the future dropped once, the task freed, no waker left, no thread
  of a pool still running. A lost wake-up shows as a deadlock.
- **A model of a whole executor ends as a runtime does** (`Run::shut_down`, as `SnapRuntime::shut_down`): a clean shutdown waits for the tasks,
  so one that nobody runs is a deadlock. A runtime that shuts down takes no new task: a model whose task spawns another waits for that before it
  shuts down.
- **A model has to be seen failing.** Change the line it guards, in the shipped file, and run it; put the file back. A model that still passes does
  not guard that line: say so, or make it stronger.
- **Loom differs from std** (`docs/GOTCHAS.md`):
  - `SeqCst` loads and stores are weaker: the atomics of `io/src/sync.rs`, `task/src/task/sync.rs` and `executor/src/primitives.rs` add fences.
  - Its `unpark` wakes a thread out of a lock or a `join`, and forgets one that came early: `io/src/sync.rs` has a `park` and an `unpark` of its own.
  - A thread that is about to `try_lock` does not run while another has the lock: the `Mutex` of `io/src/sync.rs` lets one try at a time.
  - A wait with a limit has none, and the clock stands still: a limit that is given has always passed.
  - A switch of threads comes only at an operation on a loom type: a destructor that must be seen half-way calls `loom::thread::yield_now`
    (`Counted` in `task/src/models/rig.rs`).
  - A model takes the same way each time it is run: no `HashMap` of std's where its order decides who is woken first (`primitives::HashMap`).
  - A thread-local of std's is one for all threads of a model: `thread_local!` comes from `sync` or `primitives`.
- A deadlock aborts the test process: run the model alone, `just loom small <name>`, and read the first panic.
- `unwrap` is allowed here: a model may fail with it.
