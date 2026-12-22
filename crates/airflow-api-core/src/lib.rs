//! The application layer shared by the REST front door and the Dioxus server functions.
//!
//! The REST glue in `airflow-api-server` and a `#[server]` function must answer the same bytes
//! from the same code. This crate owns that call surface: the Pools/Variables/Connections reads,
//! the public Dag list and the native `/ui/*` BFF endpoints. Domain SQL still lives in
//! `airflow-dags` / `airflow-conn`; this layer composes it, adds the BFF shapes and returns the
//! FastAPI-compatible error bodies.
//!
//! Decision 12: every page PR ports the `/ui/*` endpoints it uses here; Dioxus server functions
//! never call the Python fallback.

pub mod admin;
pub mod admin_write;
pub mod config;
pub mod dags;
pub mod error;
pub mod jobs;
pub mod teams;
pub mod ui;

pub use error::ApiError;
