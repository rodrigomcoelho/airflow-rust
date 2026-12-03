//! The `serialized_dag` / `dag_version` / `dag_code` write path (dag-processor U2).

#![deny(unsafe_code)]

pub mod port;

pub use port::{DagWrite, Outcome, WriteError, write_dag, write_dag_pool};
