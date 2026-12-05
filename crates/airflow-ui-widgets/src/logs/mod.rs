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
mod icons;
pub mod model;
pub mod view;

pub use ansi::{AnsiColor, AnsiSpan, AnsiStyle, UrlSegment, ansi_to_text, parse_ansi, split_urls};
pub use model::{
    ErrorDetail, ErrorFrame, HighlightColor, HighlightSegment, LOG_LEVELS, LogDisplayOptions,
    LogDownloadIdentity, LogFilters, LogGroup, LogGroupKind, LogLevel, LogParseOptions, LogPayload,
    LogRecord, LogsLabels, ParsedLogEntry, ParsedLogs, StructuredLog, VisibleLogItem, VisibleLogs,
    download_lines, download_text, extract_task_identity, group_header_marker, groups_to_expand,
    highlight_color, is_pending_state, is_pending_try, parse_content, parse_logs, search_matches,
    should_poll, split_by_search_query, visible_fields, visible_logs,
};
pub use view::{
    ExternalLog, LogSearchState, LogTry, LogsView, LogsViewProps, TaskLogContent, TaskLogHeader,
    use_incomplete_log_poll,
};

/// Log stylesheet; the shell includes it once (it only defines static classes).
pub const LOGS_CSS: &str = include_str!("../../assets/logs.css");
