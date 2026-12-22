//! Native scheduler loop: the subset the manual-run canary needs.

#![deny(unsafe_code)]

mod callback;
pub mod deadlines;
pub mod port;

pub use port::{
    ONLY_IDLE_ERROR, ONLY_IDLE_WARNING, ResolvedRun, RunActions, RunCounter, RunOptions, Scheduler,
    SchedulerConfig, SchedulerError, parse_run_options, resolve_run_options, run_loop,
};
