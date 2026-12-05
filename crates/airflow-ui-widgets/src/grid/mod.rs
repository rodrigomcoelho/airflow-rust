//! FND-10 grid: the run × task grid of the Dag, run and task-instance detail pages.
//!
//! Ports `airflow-core/src/airflow/ui/src/layouts/Details/Grid/**` from Apache Airflow 3.4.0:
//! sticky task names, virtualized task rows, one column per Dag run with a duration bar, the
//! state cells, task-group expand/collapse, run pagination, version flags, the NDJSON
//! `ti_summaries` consumer, crosshair hover and the Shift+Arrow keyboard navigation.
//!
//! ADR-119 keeps the grid client-only: the detail shell mounts it after hydration, so SSR renders
//! the shell and the first page, not these columns. [`grid::Grid`] still renders a complete,
//! static window from props, which is what the SSR tests exercise.

pub mod constants;
