//! Native `/ui/*` BFF endpoints.
//!
//! The Dioxus server functions call this module; it never reaches the Python fallback.

pub mod assets;
pub mod backfills;
pub mod bundles;
pub mod calendar;
pub mod dag_code;
pub mod dags;
pub mod dashboard;
pub mod deadlines;
pub mod dependencies;
pub mod detail;
pub mod events;
pub mod grid;
pub mod hitl;
pub mod run;
pub mod runs;
pub mod structure;
pub mod task_instance;
pub mod task_pages;
pub mod xcoms;
