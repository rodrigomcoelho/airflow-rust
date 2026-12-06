//! FND-10 grid: the run × task grid of the Dag, run and task-instance detail pages.
//!
//! Ports `airflow-core/src/airflow/ui/src/layouts/Details/Grid/**` from Apache Airflow 3.4.0:
//! sticky task names, virtualized task rows, one column per Dag run with a duration bar, the
//! state cells, task-group expand/collapse, run pagination, version flags, the NDJSON
//! `ti_summaries` consumer, crosshair hover and the Shift+Arrow keyboard navigation.
//!
//! ADR-119 keeps the grid client-only: the detail shell mounts it after hydration, so SSR renders
//! the shell and the first page, not these columns. [`grid::Grid`] renders a complete static
//! window when `virtualize` is off (the SSR tests and the gallery) and the measured row window
//! when it is on (the default).

pub mod constants;
pub mod icons;
pub mod model;
pub mod navigation;
pub mod render;
pub mod scroll;
pub mod stream;
pub mod strings;
pub mod virtual_window;

pub use model::{
    FlattenedGrid, GridRunWithVersionFlags, GridTask, PaginationState, VersionIndicatorMode,
    compute_pagination_state, flatten_nodes, max_run_duration, run_bar_height,
    runs_with_version_flags,
};
pub use navigation::{
    GridNavigation, NavigationDirection, NavigationIndices, NavigationMode, next_indices,
    shortcut_direction,
};
pub use render::{GRID_CSS, Grid, GridHover, GridProps, GridSelection};
pub use scroll::{ScrollRestore, ScrollTarget};
pub use stream::{NdjsonBuffer, parse_ndjson};
pub use strings::GridStrings;
pub use virtual_window::{ScrollMetrics, VirtualWindow, visible_window};
