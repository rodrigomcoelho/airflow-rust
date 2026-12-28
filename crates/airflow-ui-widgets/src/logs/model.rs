//! Pure-Rust parsing of task logs for the viewer.
//!
//! This module ports `useLogs.tsx`, `renderStructuredLog.tsx`, `useLogGroups.tsx`, `utils.ts` and
//! `logDownloadContent` from
//! `airflow-core/src/airflow/ui/src/pages/TaskInstance/Logs` and
//! `.../src/components/renderStructuredLog.tsx` (Apache Airflow 3.4.0). It has no DOM dependency:
//! the widgets in [`super::view`] render the [`ParsedLogs`] produced here.
//!
//! The log endpoint returns `content` as either a JSON array or newline-delimited JSON. Each item
//! is either a plain string (legacy logs) or a structlog object with `event`, `timestamp`,
//! `level`, `logger` and extra fields. `::group::name` / `::endgroup::` lines fold the viewer.

use std::collections::{BTreeMap, BTreeSet};

use airflow_ui_kit::Palette;
use serde_json::Value;

use super::ansi::ansi_to_text;

/// The log levels the filter offers, in `utils/logs.ts` order.
pub const LOG_LEVELS: [LogLevel; 5] = [
    LogLevel::Debug,
    LogLevel::Info,
    LogLevel::Warning,
    LogLevel::Error,
    LogLevel::Critical,
];

/// A structured log level.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub enum LogLevel {
    /// `debug`.
    Debug,
    /// `info`.
    Info,
    /// `warning`.
    Warning,
    /// `error`.
    Error,
    /// `critical`.
    Critical,
}

impl LogLevel {
    /// Every level in filter order.
    pub const ALL: [Self; 5] = LOG_LEVELS;

    /// Parses the API string (`logLevelOptions` values).
    pub fn from_api(value: &str) -> Option<Self> {
        LOG_LEVELS.into_iter().find(|level| level.as_str() == value)
    }

    /// The API string.
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Debug => "debug",
            Self::Info => "info",
            Self::Warning => "warning",
            Self::Error => "error",
            Self::Critical => "critical",
        }
    }

    /// The label shown in the badge and filter (`dag:logs.<level>`).
    pub const fn label(self) -> &'static str {
        match self {
            Self::Debug => "DEBUG",
            Self::Info => "INFO",
            Self::Warning => "WARNING",
            Self::Error => "ERROR",
            Self::Critical => "CRITICAL",
        }
    }

    /// The Chakra palette from `logLevelColorMapping`.
    pub const fn palette(self) -> Palette {
        match self {
            Self::Debug => Palette::Gray,
            Self::Info => Palette::Green,
            Self::Warning => Palette::Yellow,
            Self::Error => Palette::Orange,
            Self::Critical => Palette::Red,
        }
    }
}

/// The fields bound once per task-instance process; shown as a preamble, never per line.
pub const TI_CONTEXT_FIELDS: [&str; 6] = [
    "ti_id",
    "dag_id",
    "task_id",
    "run_id",
    "try_number",
    "map_index",
];

/// The fields hidden when "Show Source" is off (plus `logger`, renamed `source`).
pub const SOURCE_FIELDS: [&str; 5] = ["logger", "chan", "lineno", "filename", "loc"];

/// The pending states from `isStatePending` in `utils/query.ts`.
pub const PENDING_STATES: [&str; 8] = [
    "awaiting_input",
    "deferred",
    "scheduled",
    "running",
    "up_for_reschedule",
    "up_for_retry",
    "queued",
    "restarting",
];

/// One item of `TaskInstancesLogResponse["content"]`.
#[derive(Clone, Debug, PartialEq)]
pub enum LogRecord {
    /// A plain string line, possibly with ANSI SGR codes.
    Text(String),
    /// A structlog JSON object.
    Structured(StructuredLog),
}

impl LogRecord {
    /// The text the group-marker scan uses: the raw string or `event`.
    fn marker_text(&self) -> &str {
        match self {
            Self::Text(text) => text,
            Self::Structured(line) => &line.event,
        }
    }
}

/// A structlog line.
#[derive(Clone, Debug, PartialEq)]
pub struct StructuredLog {
    /// `timestamp`, when present.
    pub timestamp: Option<String>,
    /// `level`, when present and a string.
    pub level: Option<String>,
    /// `event`.
    pub event: String,
    /// `logger`, used for the source filter and the `source=` field.
    pub logger: Option<String>,
    /// Every other key, in input order.
    pub fields: Vec<(String, Value)>,
    /// `error_detail`, the structured traceback.
    pub details: Vec<ErrorDetail>,
}

/// One error in `error_detail`.
#[derive(Clone, Debug, PartialEq)]
pub struct ErrorDetail {
    /// Exception type.
    pub exc_type: String,
    /// Exception message.
    pub exc_value: String,
    /// Traceback frames, outermost first.
    pub frames: Vec<ErrorFrame>,
}

/// One traceback frame.
#[derive(Clone, Debug, PartialEq)]
pub struct ErrorFrame {
    /// Source file.
    pub filename: String,
    /// Source line number, kept as display text.
    pub lineno: String,
    /// The source line, when the backend includes it.
    pub line: Option<String>,
    /// Function name.
    pub name: String,
}

impl ErrorFrame {
    /// Whether the frame lives in user code (not site-packages/dist-packages).
    ///
    /// Source: `isUserCodeFrame` in `utils/logs.ts`.
    pub fn is_user_code(&self) -> bool {
        !self.filename.contains("/site-packages/")
            && !self.filename.contains("/dist-packages/")
            && !self.filename.contains("\\site-packages\\")
            && !self.filename.contains("\\dist-packages\\")
    }
}

/// Parses the API `content` (a JSON array, a single object, or NDJSON).
///
/// Malformed NDJSON yields an empty list, like `parseStreamingLogContent`.
pub fn parse_content(raw: &str) -> Vec<LogRecord> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return Vec::new();
    }
    if let Ok(value) = serde_json::from_str::<Value>(trimmed) {
        return records_from_value(&value);
    }
    let mut records = Vec::new();
    for line in trimmed.lines().filter(|line| !line.trim().is_empty()) {
        let Ok(value) = serde_json::from_str::<Value>(line) else {
            return Vec::new();
        };
        records.extend(records_from_value(&value));
    }
    records
}

/// Parses an already-decoded `content` value.
pub fn records_from_value(value: &Value) -> Vec<LogRecord> {
    match value {
        Value::Array(items) => items.iter().filter_map(record_from_value).collect(),
        Value::Object(map) => match map.get("content") {
            Some(content) => records_from_value(content),
            None => record_from_value(value).into_iter().collect(),
        },
        _ => record_from_value(value).into_iter().collect(),
    }
}

fn record_from_value(value: &Value) -> Option<LogRecord> {
    match value {
        Value::String(text) => Some(LogRecord::Text(text.clone())),
        Value::Object(_) => structured_from_value(value).map(LogRecord::Structured),
        _ => None,
    }
}

fn structured_from_value(value: &Value) -> Option<StructuredLog> {
    let map = value.as_object()?;
    let event = map.get("event").map(event_text).unwrap_or_default();
    let timestamp = map
        .get("timestamp")
        .and_then(Value::as_str)
        .map(str::to_string);
    let level = map.get("level").and_then(Value::as_str).map(str::to_string);
    let logger = map
        .get("logger")
        .and_then(Value::as_str)
        .map(str::to_string);
    let details = map
        .get("error_detail")
        .and_then(Value::as_array)
        .map(|errors| errors.iter().filter_map(error_detail_from_value).collect())
        .unwrap_or_default();
    let fields = map
        .iter()
        .filter(|(key, _)| {
            !matches!(
                key.as_str(),
                "event" | "timestamp" | "level" | "error_detail"
            )
        })
        .map(|(key, value)| (key.clone(), value.clone()))
        .collect();
    Some(StructuredLog {
        timestamp,
        level,
        event,
        logger,
        fields,
        details,
    })
}

fn event_text(value: &Value) -> String {
    match value {
        Value::String(text) => text.clone(),
        Value::Null => String::new(),
        other => other.to_string(),
    }
}

fn error_detail_from_value(value: &Value) -> Option<ErrorDetail> {
    let map = value.as_object()?;
    let frames = map
        .get("frames")
        .and_then(Value::as_array)
        .map(|frames| frames.iter().filter_map(error_frame_from_value).collect())
        .unwrap_or_default();
    Some(ErrorDetail {
        exc_type: map
            .get("exc_type")
            .and_then(Value::as_str)
            .unwrap_or("Exception")
            .to_string(),
        exc_value: map.get("exc_value").map(event_text).unwrap_or_default(),
        frames,
    })
}

fn error_frame_from_value(value: &Value) -> Option<ErrorFrame> {
    let map = value.as_object()?;
    Some(ErrorFrame {
        filename: map
            .get("filename")
            .and_then(Value::as_str)
            .unwrap_or_default()
            .to_string(),
        lineno: map
            .get("lineno")
            .map(|line| match line {
                Value::String(text) => text.clone(),
                other => other.to_string(),
            })
            .unwrap_or_default(),
        line: map.get("line").and_then(Value::as_str).map(str::to_string),
        name: map
            .get("name")
            .and_then(Value::as_str)
            .unwrap_or_default()
            .to_string(),
    })
}

/// The level/source filters, mirroring the repeated `log_level` / `source` URL keys.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct LogFilters {
    /// Selected levels; empty means all.
    pub levels: Vec<LogLevel>,
    /// Selected loggers; empty means all.
    pub sources: Vec<String>,
}

/// Display toggles from the log settings menu.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct LogDisplayOptions {
    /// Show the structured timestamp (`default true`).
    pub show_timestamp: bool,
    /// Show the level prefix (`default true`).
    pub show_level: bool,
    /// Show source fields (`default false`, from `log_show_source`).
    pub show_source: bool,
    /// Wrap long lines (`default false`, from `default_wrap`).
    pub wrap: bool,
}

impl Default for LogDisplayOptions {
    fn default() -> Self {
        Self {
            show_timestamp: true,
            show_level: true,
            show_source: false,
            wrap: false,
        }
    }
}

/// English labels used by the parser output and widgets.
///
/// The page should pass the `dag:logs.*` / `common:*` / `components:*` strings
/// resolved by `airflow-ui-i18n` (FND-03); the defaults are the upstream `en`
/// values so SSR tests and the screenshot gallery do not depend on the locale
/// context.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct LogsLabels {
    /// `dag:logs.allLevels`.
    pub all_levels: String,
    /// `dag:logs.allSources`.
    pub all_sources: String,
    /// `dag:logs.search.placeholder`.
    pub search_placeholder: String,
    /// `dag:logs.search.matchCount` (`{{current}} of {{total}}`).
    pub search_match_count: String,
    /// `dag:logs.search.noMatches`.
    pub search_no_matches: String,
    /// Previous-match button label.
    pub search_previous: String,
    /// Next-match button label.
    pub search_next: String,
    /// `dag:logs.settings`.
    pub settings: String,
    /// `common:wrap.wrap`.
    pub wrap: String,
    /// `common:wrap.unwrap`.
    pub unwrap: String,
    /// `common:timestamp.show`.
    pub show_timestamps: String,
    /// `common:timestamp.hide`.
    pub hide_timestamps: String,
    /// `common:logLevel.show`.
    pub show_log_levels: String,
    /// `common:logLevel.hide`.
    pub hide_log_levels: String,
    /// `common:expand.expand`.
    pub expand: String,
    /// `common:expand.collapse`.
    pub collapse: String,
    /// `common:source.show`.
    pub show_source: String,
    /// `common:source.hide`.
    pub hide_source: String,
    /// `common:fullscreen.tooltip`.
    pub fullscreen: String,
    /// `common:download.tooltip`.
    pub download: String,
    /// `components:clipboard.copy`.
    pub copy: String,
    /// `dag:logs.viewInExternal`.
    pub view_in_external: String,
    /// `components:taskTries`.
    pub task_tries: String,
    /// `components:taskTryPlaceholder`.
    pub task_try: String,
    /// `dag:logs.noTryNumber`.
    pub no_try_number: String,
    /// `dag:logs.tryNotStarted`.
    pub try_not_started: String,
    /// `dag:logs.waitingToRetry`.
    pub waiting_to_retry: String,
    /// `dag:logs.viewFailedTry`.
    pub view_failed_try: String,
    /// `dag:logs.viewPreviousTry`.
    pub view_previous_try: String,
    /// `components:logs.file`.
    pub file: String,
    /// `components:logs.location` (`line {{line}} in {{name}}`).
    pub location: String,
    /// The synthetic task-identity preamble label.
    pub task_identity: String,
    /// `Unable to show logs. There was an error parsing logs.`
    pub parse_warning: String,
    /// `common:scroll.tooltip` for the top button.
    pub scroll_top: String,
    /// `common:scroll.tooltip` for the bottom button.
    pub scroll_bottom: String,
}

impl Default for LogsLabels {
    fn default() -> Self {
        Self {
            all_levels: "All Log Levels".into(),
            all_sources: "All Sources".into(),
            search_placeholder: "Search logs...".into(),
            search_match_count: "{{current}} of {{total}}".into(),
            search_no_matches: "No matches".into(),
            search_previous: "Previous match".into(),
            search_next: "Next match".into(),
            settings: "Log Settings".into(),
            wrap: "Wrap".into(),
            unwrap: "Unwrap".into(),
            show_timestamps: "Show Timestamps".into(),
            hide_timestamps: "Hide Timestamps".into(),
            show_log_levels: "Show Log Levels".into(),
            hide_log_levels: "Hide Log Levels".into(),
            expand: "Expand".into(),
            collapse: "Collapse".into(),
            show_source: "Show Source".into(),
            hide_source: "Hide Source".into(),
            fullscreen: "Press f for fullscreen".into(),
            download: "Press d to download logs".into(),
            copy: "Copy".into(),
            view_in_external: "View logs in {{name}} (attempt {{attempt}})".into(),
            task_tries: "Task Tries".into(),
            task_try: "Task Try".into(),
            no_try_number: "No try number".into(),
            try_not_started: "This try hasn't started yet.".into(),
            waiting_to_retry: "Try {{tryNumber}} is waiting to retry.".into(),
            view_failed_try: "View logs for failed try {{tryNumber}}".into(),
            view_previous_try: "View logs for previous try {{tryNumber}}".into(),
            file: "File".into(),
            location: "line {{line}} in {{name}}".into(),
            task_identity: "Task Identity".into(),
            parse_warning: "Unable to show logs. There was an error parsing logs.".into(),
            scroll_top: "Scroll to top".into(),
            scroll_bottom: "Scroll to bottom".into(),
        }
    }
}

impl LogsLabels {
    /// `matchCount` interpolation.
    pub fn match_count(&self, current: usize, total: usize) -> String {
        self.search_match_count
            .replace("{{current}}", &current.to_string())
            .replace("{{total}}", &total.to_string())
    }

    /// `logs.viewInExternal` interpolation.
    pub fn view_in_external(&self, name: &str, attempt: u32) -> String {
        self.view_in_external
            .replace("{{name}}", name)
            .replace("{{attempt}}", &attempt.to_string())
    }

    /// `waitingToRetry` interpolation.
    pub fn waiting_to_retry(&self, try_number: u32) -> String {
        self.waiting_to_retry
            .replace("{{tryNumber}}", &try_number.to_string())
    }

    /// `viewFailedTry` interpolation.
    pub fn view_failed_try(&self, try_number: u32) -> String {
        self.view_failed_try
            .replace("{{tryNumber}}", &try_number.to_string())
    }

    /// `viewPreviousTry` interpolation.
    pub fn view_previous_try(&self, try_number: u32) -> String {
        self.view_previous_try
            .replace("{{tryNumber}}", &try_number.to_string())
    }

    /// `components:logs.location` interpolation.
    pub fn location(&self, line: &str, name: &str) -> String {
        self.location
            .replace("{{line}}", line)
            .replace("{{name}}", name)
    }
}

/// Parsing options: filters, display toggles, timezone and truncation.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct LogParseOptions {
    /// Level and source filters.
    pub filters: LogFilters,
    /// Timestamp/level/source visibility (wrap is a widget concern but kept here
    /// so the page has one settings object).
    pub display: LogDisplayOptions,
    /// IANA timezone used for the displayed timestamp (search/copy text).
    pub timezone: String,
    /// Keep only the last N content items; `None` keeps everything.
    pub limit: Option<usize>,
    /// Labels used in the text pipeline.
    pub labels: LogsLabels,
}

/// A parsed log line's payload.
#[derive(Clone, Debug, PartialEq)]
pub enum LogPayload {
    /// A plain string line (may contain ANSI SGR).
    Text(String),
    /// A structured JSON line.
    Structured(StructuredLog),
    /// A `::group::name` header; the string is the name.
    GroupHeader(String),
    /// The synthetic task-identity preamble.
    TaskIdentity(Vec<(String, String)>),
}

/// Whether a group entry is the fold header or a member line.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum LogGroupKind {
    /// The `::group::` header row.
    Header,
    /// A line inside the group.
    Line,
}

/// Group membership of a parsed entry.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct LogGroup {
    /// Sequential group id.
    pub id: usize,
    /// Nesting level; outermost group is 0.
    pub level: usize,
    /// Parent group id for nested groups.
    pub parent_id: Option<usize>,
    /// Header or member.
    pub kind: LogGroupKind,
}

/// One row of the viewer.
#[derive(Clone, Debug, PartialEq)]
pub struct ParsedLogEntry {
    /// Display-filtered payload.
    pub payload: LogPayload,
    /// Group membership.
    pub group: Option<LogGroup>,
    /// Zero-based line number shown in the gutter; group markers have none.
    pub line_number: Option<usize>,
    /// Raw timestamp, used by the `Time` cell and the copy handler.
    pub timestamp: Option<String>,
    /// Plain rendered text used by search, copy and download.
    pub text: String,
}

/// The parse result the widgets consume.
#[derive(Clone, Debug, PartialEq)]
pub struct ParsedLogs {
    /// Rows in display order, including group headers and the TI preamble.
    pub entries: Vec<ParsedLogEntry>,
    /// Every logger seen before filtering, in first-seen order.
    pub sources: Vec<String>,
    /// The display toggles used to build `entries`.
    pub display: LogDisplayOptions,
}

/// Parses the content into viewer rows.
pub fn parse_logs(records: &[LogRecord], options: &LogParseOptions) -> ParsedLogs {
    let records = truncate(records, options.limit);
    let sources = collect_sources(records);
    let line_numbers = line_numbers(records);
    let mut entries = Vec::new();

    for (index, record) in records.iter().enumerate() {
        if !passes_filters(record, &options.filters) {
            continue;
        }
        let text = display_text(
            record,
            &options.filters,
            &options.display,
            &options.timezone,
            &options.labels,
        );
        let payload = match record {
            LogRecord::Text(raw) => LogPayload::Text(raw.clone()),
            LogRecord::Structured(line) => LogPayload::Structured(line.clone()),
        };
        entries.push(ParsedLogEntry {
            payload,
            group: None,
            line_number: line_numbers[index],
            timestamp: match record {
                LogRecord::Text(_) => None,
                LogRecord::Structured(line) => line.timestamp.clone(),
            },
            text,
        });
    }

    fold_groups(&mut entries);
    insert_task_identity(&mut entries, records, &options.labels);

    ParsedLogs {
        entries,
        sources,
        display: options.display.clone(),
    }
}

fn truncate(records: &[LogRecord], limit: Option<usize>) -> &[LogRecord] {
    match limit {
        Some(limit) if limit > 0 && records.len() > limit => &records[records.len() - limit..],
        _ => records,
    }
}

fn collect_sources(records: &[LogRecord]) -> Vec<String> {
    let mut sources: Vec<String> = Vec::new();
    for record in records {
        if let LogRecord::Structured(line) = record
            && let Some(logger) = &line.logger
            && !sources.contains(logger)
        {
            sources.push(logger.clone());
        }
    }
    sources
}

/// Line numbers are assigned over every item; group directives do not consume one.
fn line_numbers(records: &[LogRecord]) -> Vec<Option<usize>> {
    let mut next = 0;
    records
        .iter()
        .map(|record| {
            let text = record.marker_text();
            if text.contains("::group::") || text.contains("::endgroup::") {
                return None;
            }
            let current = next;
            next += 1;
            Some(current)
        })
        .collect()
}

fn passes_filters(record: &LogRecord, filters: &LogFilters) -> bool {
    match record {
        LogRecord::Text(_) => true,
        LogRecord::Structured(line) => structured_passes(line, filters),
    }
}

/// Builds the rendered text of one record, or `""` when a filter excludes it.
fn display_text(
    record: &LogRecord,
    filters: &LogFilters,
    display: &LogDisplayOptions,
    timezone: &str,
    labels: &LogsLabels,
) -> String {
    match record {
        LogRecord::Text(raw) => ansi_to_text(raw),
        LogRecord::Structured(line) => {
            structured_text(line, filters, display, timezone, labels, false)
        }
    }
}

fn structured_text(
    line: &StructuredLog,
    filters: &LogFilters,
    display: &LogDisplayOptions,
    timezone: &str,
    labels: &LogsLabels,
    text_mode: bool,
) -> String {
    if !structured_passes(line, filters) {
        return String::new();
    }
    let mut out = String::new();
    if let Some(timestamp) = line.timestamp.as_deref().filter(|value| !value.is_empty())
        && display.show_timestamp
    {
        out.push('[');
        out.push_str(&display_timestamp(timestamp, timezone));
        out.push_str("] ");
    }
    if let Some(level) = &line.level
        && display.show_level
    {
        out.push_str(&level.to_uppercase());
        out.push_str(" - ");
    }
    if text_mode {
        out.push_str(&line.event);
    } else {
        out.push_str(&ansi_to_text(&line.event));
    }
    for (key, value) in visible_fields_with(line, display.show_source, text_mode) {
        out.push(' ');
        out.push_str(&key);
        out.push('=');
        out.push_str(&value);
    }
    if !line.details.is_empty() {
        out.push(' ');
        out.push_str(&details_text(line, labels, text_mode));
    }
    out
}

fn structured_passes(line: &StructuredLog, filters: &LogFilters) -> bool {
    if !filters.levels.is_empty() {
        let Some(level) = line.level.as_deref().and_then(LogLevel::from_api) else {
            return false;
        };
        if !filters.levels.contains(&level) {
            return false;
        }
    }
    if !filters.sources.is_empty() {
        let Some(logger) = &line.logger else {
            return false;
        };
        if !filters.sources.contains(logger) {
            return false;
        }
    }
    true
}

fn display_timestamp(timestamp: &str, timezone: &str) -> String {
    airflow_ui_kit::format_datetime(timestamp, timezone, airflow_ui_kit::DEFAULT_DATETIME_FORMAT)
        .map(|(text, _)| text)
        .unwrap_or_else(|| timestamp.to_string())
}

/// The structured fields after removing TI context, merging `filename:lineno`
/// into `loc`, and hiding source fields when requested.
pub fn visible_fields(line: &StructuredLog, show_source: bool) -> Vec<(String, String)> {
    visible_fields_with(line, show_source, false)
}

fn visible_fields_with(
    line: &StructuredLog,
    show_source: bool,
    text_mode: bool,
) -> Vec<(String, String)> {
    let mut fields = Vec::new();
    let mut filename = None;
    let mut lineno = None;
    for (key, value) in &line.fields {
        if TI_CONTEXT_FIELDS.contains(&key.as_str()) {
            continue;
        }
        if key == "filename" {
            filename = Some(value_to_text(value, text_mode));
            continue;
        }
        if key == "lineno" {
            lineno = Some(value_to_text(value, text_mode));
            continue;
        }
        if !show_source && SOURCE_FIELDS.contains(&key.as_str()) {
            continue;
        }
        let name = if key == "logger" { "source" } else { key };
        fields.push((name.to_string(), value_to_text(value, text_mode)));
    }
    if let (Some(filename), Some(lineno)) = (filename, lineno) {
        fields.push(("loc".to_string(), format!("{filename}:{lineno}")));
    }
    fields
}

/// `String(value)` for a scalar and `JSON.stringify` for objects, like
/// `renderStructuredLog.tsx`. In display mode `null` renders nothing.
pub fn value_to_text(value: &Value, text_mode: bool) -> String {
    match value {
        Value::Null => {
            if text_mode {
                "null".to_string()
            } else {
                String::new()
            }
        }
        Value::String(text) => text.clone(),
        other => other.to_string(),
    }
}

fn details_text(line: &StructuredLog, labels: &LogsLabels, text_mode: bool) -> String {
    let errors: Vec<String> = line
        .details
        .iter()
        .map(|error| {
            let frames: Vec<String> = error
                .frames
                .iter()
                .map(|frame| {
                    if text_mode {
                        let source = frame
                            .line
                            .as_deref()
                            .map(|line| format!("      {line}\n"))
                            .unwrap_or_default();
                        format!(
                            "    {} {}, {}\n{source}",
                            labels.file,
                            frame.filename,
                            labels.location(&frame.lineno, &frame.name)
                        )
                    } else {
                        let source = frame
                            .line
                            .as_deref()
                            .map(|line| format!(" {line}"))
                            .unwrap_or_default();
                        format!(
                            "{} \"{}\", {}{source}",
                            labels.file,
                            frame.filename,
                            labels.location(&frame.lineno, &frame.name)
                        )
                    }
                })
                .collect();
            let frames = frames.join(if text_mode { "" } else { " " });
            if text_mode {
                format!("{}: {}\n{frames}", error.exc_type, error.exc_value)
            } else if frames.is_empty() {
                format!("{}: {}", error.exc_type, error.exc_value)
            } else {
                format!("{}: {} {frames}", error.exc_type, error.exc_value)
            }
        })
        .collect();
    errors.join(" ")
}

fn fold_groups(entries: &mut Vec<ParsedLogEntry>) {
    struct Group {
        id: usize,
        level: usize,
        header_index: usize,
    }

    let mut stack: Vec<Group> = Vec::new();
    let mut next_id = 0;
    let mut result: Vec<ParsedLogEntry> = Vec::with_capacity(entries.len());

    for mut entry in entries.drain(..) {
        if entry.text.contains("::group::") {
            let name = entry
                .text
                .split("::group::")
                .nth(1)
                .unwrap_or_default()
                .to_string();
            let id = next_id;
            next_id += 1;
            let level = stack.len();
            let parent_id = stack.last().map(|group| group.id);
            stack.push(Group {
                id,
                level,
                header_index: result.len(),
            });
            entry.payload = LogPayload::GroupHeader(name);
            entry.text = match &entry.payload {
                LogPayload::GroupHeader(name) => name.clone(),
                _ => String::new(),
            };
            entry.group = Some(LogGroup {
                id,
                level,
                parent_id,
                kind: LogGroupKind::Header,
            });
            result.push(entry);
            continue;
        }
        if entry.text.contains("::endgroup::") {
            if let Some(group) = stack.pop()
                && result.len() == group.header_index + 1
            {
                result.pop();
            }
            continue;
        }
        if let Some(group) = stack.last() {
            entry.group = Some(LogGroup {
                id: group.id,
                level: group.level,
                parent_id: None,
                kind: LogGroupKind::Line,
            });
        }
        result.push(entry);
    }

    *entries = result;
}

fn insert_task_identity(
    entries: &mut Vec<ParsedLogEntry>,
    records: &[LogRecord],
    labels: &LogsLabels,
) {
    let Some(context) = extract_task_identity(records) else {
        return;
    };
    let pre_execute = entries.iter().position(|entry| {
        entry.group.is_some_and(|group| group.kind == LogGroupKind::Header)
            && matches!(&entry.payload, LogPayload::GroupHeader(name) if name.starts_with("Pre Execute"))
    });
    let group = pre_execute
        .and_then(|index| entries[index].group)
        .map(|group| LogGroup {
            id: group.id,
            level: group.level,
            parent_id: Some(group.id),
            kind: LogGroupKind::Line,
        });
    let insert_at = pre_execute.map(|index| index + 1).unwrap_or(0);
    let mut text = format!("{} ", labels.task_identity);
    text.push_str(
        &context
            .iter()
            .map(|(key, value)| format!("{key}={value}"))
            .collect::<Vec<_>>()
            .join(" "),
    );
    entries.insert(
        insert_at,
        ParsedLogEntry {
            payload: LogPayload::TaskIdentity(context),
            group,
            line_number: None,
            timestamp: None,
            text,
        },
    );
}

/// The first non-null TI context from the structured lines, in field order.
pub fn extract_task_identity(records: &[LogRecord]) -> Option<Vec<(String, String)>> {
    for record in records {
        let LogRecord::Structured(line) = record else {
            continue;
        };
        let context: Vec<(String, String)> = TI_CONTEXT_FIELDS
            .iter()
            .filter_map(|field| {
                line.fields
                    .iter()
                    .find(|(key, value)| key == field && !value.is_null())
                    .map(|(_, value)| ((*field).to_string(), value_to_text(value, true)))
            })
            .collect();
        if !context.is_empty() {
            return Some(context);
        }
    }
    None
}

/// Download lines in the upstream text pipeline, before the empty-line filter.
///
/// The TI preamble is inserted after `::group::Pre Execute`, or at the top.
pub fn download_lines(records: &[LogRecord], options: &LogParseOptions) -> Vec<String> {
    let mut lines: Vec<String> = records
        .iter()
        .map(|record| match record {
            LogRecord::Text(raw) => raw.clone(),
            LogRecord::Structured(line) => structured_text(
                line,
                &options.filters,
                &options.display,
                &options.timezone,
                &options.labels,
                true,
            ),
        })
        .collect();
    if let Some(context) = extract_task_identity(records) {
        let marker = records
            .iter()
            .position(|record| record.marker_text().contains("::group::Pre Execute"));
        let mut preamble = format!("{} ", options.labels.task_identity);
        preamble.push_str(
            &context
                .iter()
                .map(|(key, value)| format!("{key}={value}"))
                .collect::<Vec<_>>()
                .join(" "),
        );
        lines.insert(marker.map(|index| index + 1).unwrap_or(0), preamble);
    }
    lines
}

/// The copied/downloaded log: non-empty download lines joined by a newline.
pub fn download_text(records: &[LogRecord], options: &LogParseOptions) -> String {
    download_lines(records, options)
        .into_iter()
        .filter(|line| !line.is_empty())
        .collect::<Vec<_>>()
        .join("\n")
}

/// The identity in the upstream download filename.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct LogDownloadIdentity {
    /// `dag_id`.
    pub dag_id: String,
    /// `dag_run_id`.
    pub dag_run_id: String,
    /// `task_id`.
    pub task_id: String,
    /// `map_index`; the API default is `-1`.
    pub map_index: i64,
    /// Selected attempt.
    pub try_number: u32,
}

impl LogDownloadIdentity {
    /// `logs_{dag}_{run}_{task}_{map}_{try}.txt`.
    pub fn filename(&self) -> String {
        format!(
            "logs_{}_{}_{}_{}_{}.txt",
            self.dag_id, self.dag_run_id, self.task_id, self.map_index, self.try_number
        )
    }
}

/// Indices of entries whose text contains `query`, case-insensitively.
pub fn search_matches(entries: &[ParsedLogEntry], query: &str) -> Vec<usize> {
    if query.is_empty() {
        return Vec::new();
    }
    let query = query.to_lowercase();
    entries
        .iter()
        .enumerate()
        .filter(|(_, entry)| entry.text.to_lowercase().contains(&query))
        .map(|(index, _)| index)
        .collect()
}

/// One highlight piece of a line.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct HighlightSegment {
    /// Whether this piece is a search match.
    pub highlight: bool,
    /// The text.
    pub text: String,
}

/// Splits `text` around every case-insensitive occurrence of `query`.
pub fn split_by_search_query(text: &str, query: &str) -> Vec<HighlightSegment> {
    let needle: Vec<char> = query.chars().flat_map(char::to_lowercase).collect();
    // Each lowercased char keeps the byte range of its source: `İ` lowercases to two chars.
    let haystack: Vec<(char, usize, usize)> = text
        .char_indices()
        .flat_map(|(at, c)| {
            c.to_lowercase()
                .map(move |lower| (lower, at, at + c.len_utf8()))
        })
        .collect();
    let segment = |highlight, text: &str| HighlightSegment {
        highlight,
        text: text.to_string(),
    };
    let mut segments = Vec::new();
    let mut last = 0;
    let mut index = 0;
    while !needle.is_empty() && index + needle.len() <= haystack.len() {
        let window = &haystack[index..index + needle.len()];
        let start = window[0].1;
        if start >= last && window.iter().map(|c| c.0).eq(needle.iter().copied()) {
            let end = window[needle.len() - 1].2;
            if start > last {
                segments.push(segment(false, &text[last..start]));
            }
            segments.push(segment(true, &text[start..end]));
            last = end;
            index += needle.len();
        } else {
            index += 1;
        }
    }
    if last < text.len() || segments.is_empty() {
        segments.push(segment(false, &text[last..]));
    }
    segments
}

/// One visible row and its original index.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct VisibleLogItem {
    /// Index into [`ParsedLogs::entries`].
    pub entry_index: usize,
    /// Index in the visible list.
    pub visible_index: usize,
}

/// The visible rows after applying group expansion.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct VisibleLogs {
    /// Visible rows in order.
    pub items: Vec<VisibleLogItem>,
    /// Line number → visible index (for `#line` links).
    pub line_number_to_visible: BTreeMap<usize, usize>,
    /// Entry index → visible index (for search navigation).
    pub original_to_visible: BTreeMap<usize, usize>,
}

/// Computes visible rows exactly like `useLogGroups.tsx`.
pub fn visible_logs(entries: &[ParsedLogEntry], expanded_groups: &BTreeSet<usize>) -> VisibleLogs {
    let parents: BTreeMap<usize, Option<usize>> = entries
        .iter()
        .filter_map(|entry| match entry.group {
            Some(group) if group.kind == LogGroupKind::Header => Some((group.id, group.parent_id)),
            _ => None,
        })
        .collect();

    let ancestry_expanded = |group_id: usize| {
        let mut current = group_id;
        let mut guard = 0;
        loop {
            let Some(parent) = parents.get(&current).copied().flatten() else {
                return true;
            };
            if !expanded_groups.contains(&parent) {
                return false;
            }
            if parent == current || guard > parents.len() {
                return true;
            }
            current = parent;
            guard += 1;
        }
    };

    let mut visible = VisibleLogs::default();
    for (index, entry) in entries.iter().enumerate() {
        let is_visible = match entry.group {
            None => true,
            Some(group) if group.kind == LogGroupKind::Header => ancestry_expanded(group.id),
            Some(group) => expanded_groups.contains(&group.id) && ancestry_expanded(group.id),
        };
        if !is_visible {
            continue;
        }
        let visible_index = visible.items.len();
        visible.original_to_visible.insert(index, visible_index);
        if let Some(line_number) = entry.line_number {
            visible
                .line_number_to_visible
                .insert(line_number, visible_index);
        }
        visible.items.push(VisibleLogItem {
            entry_index: index,
            visible_index,
        });
    }
    visible
}

/// Groups that must expand so `current_match` is visible, including ancestors.
pub fn groups_to_expand(
    entries: &[ParsedLogEntry],
    current_match: usize,
    expanded_groups: &BTreeSet<usize>,
) -> Vec<usize> {
    let Some(entry) = entries.get(current_match) else {
        return Vec::new();
    };
    let Some(group) = entry.group else {
        return Vec::new();
    };
    let parents: BTreeMap<usize, Option<usize>> = entries
        .iter()
        .filter_map(|entry| match entry.group {
            Some(group) if group.kind == LogGroupKind::Header => Some((group.id, group.parent_id)),
            _ => None,
        })
        .collect();
    let mut groups = Vec::new();
    if group.kind == LogGroupKind::Line && !expanded_groups.contains(&group.id) {
        groups.push(group.id);
    }
    let mut current = Some(group.id);
    let mut guard = 0;
    while let Some(id) = current {
        let Some(parent) = parents.get(&id).copied().flatten() else {
            break;
        };
        if !expanded_groups.contains(&parent) && !groups.contains(&parent) {
            groups.push(parent);
        }
        if parent == id || guard > parents.len() {
            break;
        }
        current = Some(parent);
        guard += 1;
    }
    groups
}

/// The background colour priority from `getHighlightColor`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum HighlightColor {
    /// No highlight.
    Transparent,
    /// The active search match (`yellow.emphasized`).
    Current,
    /// Another search match (`yellow.subtle`).
    Match,
    /// The `#line` row from the URL (`brand.emphasized`).
    Hash,
}

/// `getHighlightColor`: current match > any match > hash row > transparent.
pub fn highlight_color(
    current: Option<usize>,
    hash: Option<usize>,
    index: usize,
    matches: Option<&BTreeSet<usize>>,
) -> HighlightColor {
    if current == Some(index) {
        return HighlightColor::Current;
    }
    if matches.is_some_and(|matches| matches.contains(&index)) {
        return HighlightColor::Match;
    }
    if hash == Some(index) {
        return HighlightColor::Hash;
    }
    HighlightColor::Transparent
}

/// `isStatePending`: the states that keep polling.
pub fn is_pending_state(state: Option<&str>) -> bool {
    state.is_none_or(|state| PENDING_STATES.contains(&state))
}

/// Whether a retry has not started, so the viewer shows the info alert instead of logs.
pub fn is_pending_try(
    historical: bool,
    selected_try: Option<u32>,
    latest_try: Option<u32>,
    state: Option<&str>,
) -> bool {
    !historical
        && selected_try.is_some()
        && selected_try == latest_try
        && (state.is_none() || state == Some("up_for_retry"))
}

/// Whether the incomplete log should keep polling.
///
/// Mirrors `useLogs`: poll unless historical, while the state is pending, or
/// while the last successful fetch is older than the task's end date.
pub fn should_poll(
    historical: bool,
    state: Option<&str>,
    data_updated_at: Option<&str>,
    end_date: Option<&str>,
) -> bool {
    if historical {
        return false;
    }
    if is_pending_state(state) {
        return true;
    }
    let Some(end_date) = end_date else {
        return false;
    };
    match data_updated_at {
        None => true,
        Some(updated) => updated < end_date,
    }
}

/// The marker shown before a group name.
pub const fn group_header_marker(expanded: bool) -> &'static str {
    if expanded { "▼" } else { "▶" }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn raw_log() -> Vec<LogRecord> {
        vec![
            LogRecord::Structured(StructuredLog {
                timestamp: Some("2025-09-11T17:44:52.597476Z".into()),
                level: Some("info".into()),
                event: "starting attempt".into(),
                logger: Some("task.stdout".into()),
                fields: vec![
                    ("logger".into(), Value::String("task.stdout".into())),
                    ("ti_id".into(), Value::String("ti-1".into())),
                    ("dag_id".into(), Value::String("canary".into())),
                    ("task_id".into(), Value::String("extract".into())),
                    ("run_id".into(), Value::String("scheduled__1".into())),
                    ("try_number".into(), Value::from(1)),
                ],
                details: Vec::new(),
            }),
            LogRecord::Text("::group::Pre Execute".into()),
            LogRecord::Structured(StructuredLog {
                timestamp: Some("2025-09-11T17:44:52.597500Z".into()),
                level: Some("warning".into()),
                event: "inside group".into(),
                logger: Some("task.stdout".into()),
                fields: vec![("logger".into(), Value::String("task.stdout".into()))],
                details: Vec::new(),
            }),
            LogRecord::Text("::endgroup::".into()),
            LogRecord::Text("\u{1b}[31mplain ansi\u{1b}[0m".into()),
        ]
    }

    fn default_options() -> LogParseOptions {
        LogParseOptions {
            timezone: "UTC".into(),
            ..LogParseOptions::default()
        }
    }

    #[test]
    fn parses_ndjson_and_json_arrays() {
        let ndjson = concat!(
            "{\"event\":\"a\",\"level\":\"info\",\"logger\":\"l\"}\n",
            "\"plain\"\n"
        );
        assert_eq!(parse_content(ndjson).len(), 2);
        let array = r#"["plain",{"event":"a","level":"info"}]"#;
        assert_eq!(parse_content(array).len(), 2);
        let response = r#"{"content":["plain",{"event":"a"}],"continuation_token":null}"#;
        assert_eq!(parse_content(response).len(), 2);
        assert!(parse_content("{not json}").is_empty());
        assert!(parse_content("{\"event\":\"a\"}\n{oops}").is_empty());
    }

    #[test]
    fn structured_fields_keep_input_order_and_details_parse() {
        let raw = r#"[
          {"event":"boom","level":"error","logger":"l","zeta":1,"alpha":"x",
           "error_detail":[{"exc_type":"ValueError","exc_value":"bad",
             "frames":[{"filename":"/dags/a.py","lineno":7,"line":"boom()","name":"run"}]}]}
        ]"#;
        let records = parse_content(raw);
        let LogRecord::Structured(line) = &records[0] else {
            panic!("structured");
        };
        assert_eq!(line.fields[0].0, "logger");
        assert_eq!(line.fields[1].0, "zeta");
        assert_eq!(line.fields[2].0, "alpha");
        assert_eq!(line.details.len(), 1);
        assert!(line.details[0].frames[0].is_user_code());
    }

    #[test]
    fn user_code_detection_matches_the_upstream_regex() {
        let frame = |filename: &str| ErrorFrame {
            filename: filename.into(),
            lineno: "1".into(),
            line: None,
            name: "f".into(),
        };
        assert!(frame("/opt/airflow/dags/a.py").is_user_code());
        assert!(frame("C:\\dags\\a.py").is_user_code());
        assert!(!frame("/usr/lib/python3/site-packages/x.py").is_user_code());
        assert!(!frame("C:\\venv\\dist-packages\\x.py").is_user_code());
    }

    #[test]
    fn filters_hide_structured_lines_but_keep_plain_lines() {
        let mut options = default_options();
        options.filters.levels = vec![LogLevel::Error];
        let parsed = parse_logs(&raw_log(), &options);
        assert!(
            parsed
                .entries
                .iter()
                .all(|entry| !matches!(entry.payload, LogPayload::Structured(_)))
        );
        assert!(
            parsed
                .entries
                .iter()
                .any(|entry| entry.text.contains("plain ansi"))
        );

        let mut options = default_options();
        options.filters.sources = vec!["other".into()];
        let parsed = parse_logs(&raw_log(), &options);
        assert!(
            parsed
                .entries
                .iter()
                .all(|entry| { !matches!(&entry.payload, LogPayload::Structured(_)) })
        );
        assert!(
            parsed
                .entries
                .iter()
                .any(|entry| entry.text.contains("plain ansi"))
        );
    }

    #[test]
    fn structured_lines_without_level_are_hidden_by_any_level_filter() {
        let records = vec![LogRecord::Structured(StructuredLog {
            timestamp: None,
            level: None,
            event: "legacy".into(),
            logger: Some("task.stdout".into()),
            fields: vec![],
            details: vec![],
        })];
        let mut options = default_options();
        options.filters.levels = vec![LogLevel::Info];
        assert!(parse_logs(&records, &options).entries.is_empty());
    }

    #[test]
    fn groups_nest_and_empty_groups_disappear() {
        let records = vec![
            LogRecord::Text("::group::Outer".into()),
            LogRecord::Text("outer line".into()),
            LogRecord::Text("::group::Inner".into()),
            LogRecord::Text("inner line".into()),
            LogRecord::Text("::endgroup::".into()),
            LogRecord::Text("::group::Empty".into()),
            LogRecord::Text("::endgroup::".into()),
            LogRecord::Text("::endgroup::".into()),
            LogRecord::Text("after".into()),
        ];
        let parsed = parse_logs(&records, &default_options());
        let headers: Vec<_> = parsed
            .entries
            .iter()
            .filter_map(|entry| match (&entry.payload, entry.group) {
                (LogPayload::GroupHeader(name), Some(group)) => {
                    Some((name.as_str(), group.level, group.parent_id, group.kind))
                }
                _ => None,
            })
            .collect();
        assert_eq!(
            headers,
            vec![
                ("Outer", 0, None, LogGroupKind::Header),
                ("Inner", 1, Some(0), LogGroupKind::Header),
            ]
        );
        assert!(!parsed.entries.iter().any(|entry| entry.text == "Empty"));
        let inner_line = parsed
            .entries
            .iter()
            .find(|entry| entry.text == "inner line")
            .unwrap();
        assert_eq!(inner_line.group.unwrap().id, 1);
        assert_eq!(inner_line.group.unwrap().level, 1);
        // Group markers do not consume line numbers: 0,1,2,3,4 for the five text rows.
        let numbers: Vec<_> = parsed
            .entries
            .iter()
            .filter_map(|entry| entry.line_number)
            .collect();
        assert_eq!(numbers, vec![0, 1, 2]);
    }

    #[test]
    fn task_identity_is_inserted_after_pre_execute_once() {
        let parsed = parse_logs(&raw_log(), &default_options());
        let preamble = parsed
            .entries
            .iter()
            .position(|entry| matches!(entry.payload, LogPayload::TaskIdentity(_)))
            .unwrap();
        let pre_execute = parsed
            .entries
            .iter()
            .position(|entry| entry.text == "Pre Execute")
            .unwrap();
        assert_eq!(preamble, pre_execute + 1);
        assert_eq!(
            parsed.entries[preamble].text,
            "Task Identity ti_id=ti-1 dag_id=canary task_id=extract run_id=scheduled__1 try_number=1"
        );
        let group = parsed.entries[preamble].group.unwrap();
        assert_eq!(group.id, parsed.entries[pre_execute].group.unwrap().id);
        assert_eq!(parsed.entries[preamble].line_number, None);
    }

    #[test]
    fn display_text_formats_timestamp_level_source_and_fields() {
        let parsed = parse_logs(&raw_log(), &default_options());
        let line = parsed
            .entries
            .iter()
            .find(|entry| entry.text.contains("inside group"))
            .unwrap();
        assert_eq!(line.text, "[2025-09-11 17:44:52] WARNING - inside group");
        assert_eq!(
            line.timestamp.as_deref(),
            Some("2025-09-11T17:44:52.597500Z")
        );

        let mut options = default_options();
        options.display.show_source = true;
        let parsed = parse_logs(&raw_log(), &options);
        let line = parsed
            .entries
            .iter()
            .find(|entry| entry.text.contains("inside group"))
            .unwrap();
        assert!(line.text.ends_with("source=task.stdout"));
    }

    #[test]
    fn filename_and_lineno_merge_into_loc_last() {
        let records = parse_content(
            r#"[{"event":"x","level":"info","logger":"l","filename":"/dags/a.py","lineno":7,"foo":"bar"}]"#,
        );
        let LogRecord::Structured(line) = &records[0] else {
            panic!()
        };
        let fields = visible_fields(line, false);
        assert_eq!(
            fields,
            vec![
                ("foo".into(), "bar".into()),
                ("loc".into(), "/dags/a.py:7".into())
            ]
        );
    }

    #[test]
    fn download_text_filters_levels_adds_preamble_and_keeps_raw_ansi() {
        let mut options = default_options();
        options.filters.levels = vec![LogLevel::Warning];
        let text = download_text(&raw_log(), &options);
        assert!(!text.contains("starting attempt"));
        assert!(text.contains("Task Identity"));
        assert!(text.contains("inside group"));
        assert!(!text.starts_with('\n'));
        let mut options = default_options();
        options.filters.levels.clear();
        assert!(download_text(&raw_log(), &options).contains("\u{1b}[31mplain ansi"));
    }

    #[test]
    fn download_filename_matches_upstream_template() {
        let identity = LogDownloadIdentity {
            dag_id: "canary".into(),
            dag_run_id: "scheduled__1".into(),
            task_id: "extract".into(),
            map_index: -1,
            try_number: 2,
        };
        assert_eq!(
            identity.filename(),
            "logs_canary_scheduled__1_extract_-1_2.txt"
        );
    }

    #[test]
    fn highlight_stays_on_the_match_after_a_character_that_grows_when_lowercased() {
        let segments = split_by_search_query("İİ error here", "error");
        let parts: Vec<_> = segments
            .iter()
            .map(|segment| (segment.text.as_str(), segment.highlight))
            .collect();
        assert_eq!(parts, [("İİ ", false), ("error", true), (" here", false)]);
    }

    #[test]
    fn search_matches_each_line_and_splits_case_insensitively() {
        let parsed = parse_logs(&raw_log(), &default_options());
        let matches = search_matches(&parsed.entries, "GROUP");
        assert_eq!(matches.len(), 1);
        let segments = split_by_search_query("aGROUPb group", "group");
        assert_eq!(
            segments,
            vec![
                HighlightSegment {
                    highlight: false,
                    text: "a".into()
                },
                HighlightSegment {
                    highlight: true,
                    text: "GROUP".into()
                },
                HighlightSegment {
                    highlight: false,
                    text: "b ".into()
                },
                HighlightSegment {
                    highlight: true,
                    text: "group".into()
                },
            ]
        );
        assert_eq!(
            split_by_search_query("no", ""),
            vec![HighlightSegment {
                highlight: false,
                text: "no".into()
            }]
        );
    }

    #[test]
    fn visibility_follows_nested_group_expansion() {
        let records = vec![
            LogRecord::Text("::group::Outer".into()),
            LogRecord::Text("outer line".into()),
            LogRecord::Text("::group::Inner".into()),
            LogRecord::Text("inner line".into()),
            LogRecord::Text("::endgroup::".into()),
            LogRecord::Text("::endgroup::".into()),
        ];
        let parsed = parse_logs(&records, &default_options());
        assert_eq!(
            visible_logs(&parsed.entries, &BTreeSet::new()).items.len(),
            1
        );
        let expanded: BTreeSet<usize> = [0].into_iter().collect();
        assert_eq!(visible_logs(&parsed.entries, &expanded).items.len(), 3);
        let both: BTreeSet<usize> = [0, 1].into_iter().collect();
        let visible = visible_logs(&parsed.entries, &both);
        assert_eq!(visible.items.len(), 4);
        assert_eq!(visible.line_number_to_visible.get(&1), Some(&3));
        let inner = parsed
            .entries
            .iter()
            .position(|entry| entry.text == "inner line")
            .unwrap();
        assert_eq!(visible.original_to_visible.get(&inner), Some(&3));
        assert_eq!(
            groups_to_expand(&parsed.entries, inner, &BTreeSet::new()),
            vec![1, 0]
        );
    }

    #[test]
    fn highlight_priority_is_current_then_match_then_hash() {
        let matches: BTreeSet<usize> = [1, 2].into_iter().collect();
        assert_eq!(
            highlight_color(Some(1), Some(1), 1, Some(&matches)),
            HighlightColor::Current
        );
        assert_eq!(
            highlight_color(Some(2), Some(1), 1, Some(&matches)),
            HighlightColor::Match
        );
        assert_eq!(
            highlight_color(Some(2), Some(3), 3, Some(&matches)),
            HighlightColor::Hash
        );
        assert_eq!(
            highlight_color(None, None, 4, None),
            HighlightColor::Transparent
        );
    }

    #[test]
    fn pending_try_and_polling_match_upstream_conditions() {
        assert!(is_pending_try(false, Some(2), Some(2), None));
        assert!(is_pending_try(
            false,
            Some(2),
            Some(2),
            Some("up_for_retry")
        ));
        assert!(!is_pending_try(false, Some(1), Some(2), None));
        assert!(!is_pending_try(true, Some(2), Some(2), None));
        assert!(!is_pending_try(false, Some(2), Some(2), Some("running")));

        assert!(should_poll(false, Some("running"), None, None));
        assert!(!should_poll(true, Some("running"), None, None));
        assert!(should_poll(
            false,
            Some("success"),
            Some("2025-01-01"),
            Some("2025-01-02")
        ));
        assert!(!should_poll(
            false,
            Some("success"),
            Some("2025-01-03"),
            Some("2025-01-02")
        ));
        assert!(!should_poll(
            false,
            Some("success"),
            Some("2025-01-03"),
            None
        ));
        assert!(should_poll(
            false,
            Some("success"),
            None,
            Some("2025-01-02")
        ));
        assert!(is_pending_state(None));
        assert!(!is_pending_state(Some("success")));
    }

    #[test]
    fn truncation_keeps_the_last_lines() {
        let mut options = default_options();
        options.limit = Some(2);
        let parsed = parse_logs(&raw_log(), &options);
        assert!(
            parsed
                .entries
                .iter()
                .all(|entry| !entry.text.contains("starting attempt"))
        );
        assert!(
            parsed
                .entries
                .iter()
                .any(|entry| entry.text.contains("plain ansi"))
        );
    }
}
