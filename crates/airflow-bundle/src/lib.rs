//! DAG bundle rows and discovery (dag-processor U3).

#![deny(unsafe_code)]

pub mod port;

pub use port::{BundleError, BundleSpec, discover, parse_specs, sync, validate};
