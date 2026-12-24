//! The native dag-processor manager (U5).

#![deny(unsafe_code)]

pub mod bundles;
pub mod next_run;
pub mod port;
pub mod store;

pub use airflow_dagrow::NextRun;
pub use port::{Config, DagProcessor, run};
pub use store::{
    CallbackRow, claim_callbacks, claim_priority_files, duplicate_warnings, import_errors,
    mark_stale, next_run_rows, replace_warnings, stale_after_threshold, upsert_next_runs,
};
