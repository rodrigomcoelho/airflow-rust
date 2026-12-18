//! `airflow version` and `GET /api/v2/version` for the 3.4.1 contract.

pub mod port;

pub use port::{VersionInfo, cli_line, json, version_info};
