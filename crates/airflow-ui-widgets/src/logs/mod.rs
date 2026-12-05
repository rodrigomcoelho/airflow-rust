//! FND-13: the task-instance log viewer.
//!
//! Ports `airflow-core/src/airflow/ui/src/pages/TaskInstance/Logs` from Apache
//! Airflow 3.4.0: ANSI colouring (`AnsiRenderer.tsx`), structured JSON logs
//! (`renderStructuredLog.tsx`), `::group::` folding (`useLogGroups.tsx`),
//! search/highlight, wrap, fullscreen, copy/download, the external-log link and
//! the try selector.
//!
//! The parser is pure Rust and lives in [`ansi`] and [`model`]; the widgets are
//! [`LogsView`], [`TaskLogHeader`] and [`TaskLogContent`]. The shell includes
//! [`LOGS_CSS`] once, like `GRAPH_CSS`.

pub mod ansi;

pub use ansi::{AnsiColor, AnsiSpan, AnsiStyle, ansi_to_text, parse_ansi};

/// Log stylesheet; the shell includes it once (it only defines static classes).
pub const LOGS_CSS: &str = "";
