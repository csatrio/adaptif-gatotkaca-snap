//! The models. Those of `queues` race two operations of the queues and of the list of sleeping workers, those of `cancel` two of a token.
//! The others run an executor, with its threads: `workers` one of the pool, `current_thread` one that runs on the thread in `block_on`,
//! `pinned` the thread of tasks that stay on one.
//!
//! Left out: what rests on time (`drain` with a limit that passes), and what rests on the promises of the real pool about threads that the
//! system refuses: `stand_in`, and `refuse_stranded` but for one model against the pool of the models (`pinned`).

mod cancel;
mod current_thread;
mod pinned;
mod queues;
mod rig;
mod workers;
