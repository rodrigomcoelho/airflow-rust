//! Native scheduler loop: the subset the manual-run canary needs.

#![deny(unsafe_code)]

pub mod deadlines;
pub mod port;

pub use port::{Scheduler, SchedulerConfig, SchedulerError, run_loop};
