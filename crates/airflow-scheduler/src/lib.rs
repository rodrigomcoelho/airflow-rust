//! Native scheduler loop: the subset the manual-run canary needs.

#![deny(unsafe_code)]

pub mod assets;
mod auto_pause;
mod callback;
pub mod dag_cache;
pub mod deadlines;
pub mod executor_events;
pub mod local_executor;
pub mod mapped;
pub mod port;
pub mod start_from_trigger;
pub mod state;

pub use port::{
    ONLY_IDLE_ERROR, ONLY_IDLE_WARNING, ResolvedRun, RunActions, RunCounter, RunOptions, Scheduler,
    SchedulerConfig, SchedulerError, parse_run_options, resolve_run_options, run_loop,
};
