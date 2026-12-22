//! `GET /api/v2/importErrors` and `GET /api/v2/eventLogs`.
//!
//! Sources: `core_api/routes/public/import_error.py:133-328`,
//! `core_api/routes/public/event_logs.py:121-342` of Airflow 3.4.1,
//! `core_api/datamodels/import_error.py:28-51`, `core_api/datamodels/event_logs.py:29-70`,
//! `common/parameters/sort.py:38-131`, `common/parameters/filter.py:112-212`,
//! `common/parameters/search.py:43-219`, `common/parameters/base.py:99-137`,
//! `common/db/common.py:41-89` and `common/cursors.py:26-176`.
//!
//! Both envelopes are `<family> + total_entries` (plus the cursor fields on event logs) in
//! declaration order; offset `total_entries` is counted before `limit`/`offset`, cursor
//! `total_entries` stops at `EXACT_COUNT_LIMIT` (`common/db/common.py:126-150`).
//!
//! The lists take the caller's [`ReadScope`]: the readable-Dag filters and the stacktrace redaction
//! run in SQL, so hidden rows leave the count too. The glue decides the scope (ADR-027).

use std::collections::HashSet;

use chrono::{DateTime, NaiveDate, NaiveDateTime, TimeZone, Utc};
use serde::Serialize;
use sqlx::{PgPool, Row};

use crate::cursor::{
    self, CursorBind, CursorValue, EXACT_COUNT_LIMIT, PreparedCursor, SortColumn, SortKind,
};

/// `[api] fallback_page_limit` and `maximum_page_limit` (`config_templates/config.yml:1946-1963`),
/// applied as `min(limit, maximum)` by `LimitFilter.depends` (`common/parameters/base.py:106-117`).
const FALLBACK_PAGE_LIMIT: i64 = 50;
const MAX_PAGE_LIMIT: i64 = 100;
/// `SortParam.MAX_SORT_PARAMS` (`common/parameters/sort.py:41`).
const MAX_ORDER_BY: usize = 10;

/// Ordering allow-list of `GET /importErrors` with the model column it resolves to
/// (`routes/public/import_error.py:142-158`); `import_error_id` is the `to_replace` alias.
const IMPORT_ERROR_ORDER: &[(&str, &str)] = &[
    ("id", r#""id""#),
    ("timestamp", r#""timestamp""#),
    ("filename", r#""filename""#),
    ("source_reference", r#""source_reference""#),
    ("bundle_name", r#""bundle_name""#),
    ("stacktrace", r#""stacktrace""#),
    ("import_error_id", r#""id""#),
];
const IMPORT_ERROR_PK: &str = r#""id""#;

/// Ordering allow-list of `GET /eventLogs` (`routes/public/event_logs.py:114-134`); `when` and
/// `event_log_id` are the `to_replace` aliases. Every column is qualified because the display-name
/// joins bring a `dag_id`/`task_id`/`id` of their own.
const EVENT_LOG_ORDER: &[(&str, &str)] = &[
    ("id", r#"l."id""#),
    ("dttm", r#"l."dttm""#),
    ("dag_id", r#"l."dag_id""#),
    ("task_id", r#"l."task_id""#),
    ("run_id", r#"l."run_id""#),
    ("event", r#"l."event""#),
    ("logical_date", r#"l."logical_date""#),
    ("owner", r#"l."owner""#),
    ("owner_display_name", r#"l."owner_display_name""#),
    ("extra", r#"l."extra""#),
    ("when", r#"l."dttm""#),
    ("event_log_id", r#"l."id""#),
];
const EVENT_LOG_PK: &str = r#"l."id""#;

const EVENT_LOG_SELECT: &str = r#"
        select l.id as id, l.dttm as dttm, l.task_instance_id::text as task_instance_id,
               l.dag_id as dag_id, l.task_id as task_id, l.run_id as run_id,
               l.map_index as map_index, l.try_number as try_number, l.event as event,
               l.logical_date as logical_date,
               l.owner_display_name as raw_owner_display_name,
               coalesce(nullif(l.owner_display_name, ''), l.owner) as owner_display_name,
               l.owner as owner, l.extra as extra,
               coalesce(nullif(d.dag_display_name, ''), d.dag_id) as dag_display_name,
               coalesce(nullif(ti.task_display_name, ''), ti.task_id) as task_display_name,
               l.team_name as team_name
        from log l
        left join dag d on d.dag_id = l.dag_id
        left join task_instance ti on ti.id = l.task_instance_id
"#;

/// `select(Log).where(Log.dttm.is_not(None))` is the base statement of both routes
/// (`routes/public/event_logs.py:213-221`); filters are appended to this prefix.
const EVENT_LOG_WHERE: &str = "where l.dttm is not null";

/// `REDACTED_STACKTRACE` (`routes/public/import_error.py`).
const REDACTED_STACKTRACE: &str =
    "REDACTED - you do not have read permission on all Dags in the file";

/// `import_error` row plus the computed `file_token` (`datamodels/import_error.py:28-44`).
#[derive(Debug, Serialize)]
pub struct ImportError {
    #[serde(rename = "import_error_id")]
    pub id: i32,
    pub timestamp: String,
    pub filename: String,
    pub source_reference: Option<String>,
    pub bundle_name: Option<String>,
    #[serde(rename = "stack_trace")]
    pub stacktrace: String,
    pub file_token: String,
}

#[derive(Debug, Serialize)]
pub struct ImportErrorCollection {
    pub import_errors: Vec<ImportError>,
    pub total_entries: i64,
}

/// `log` row with the two display names (`datamodels/event_logs.py:29-51`).
#[derive(Debug, Serialize)]
pub struct EventLog {
    #[serde(rename = "event_log_id")]
    pub id: i32,
    #[serde(rename = "when")]
    pub dttm: String,
    pub task_instance_id: Option<String>,
    pub dag_id: Option<String>,
    pub task_id: Option<String>,
    pub run_id: Option<String>,
    pub map_index: Option<i32>,
    pub try_number: Option<i32>,
    pub event: String,
    pub logical_date: Option<String>,
    pub owner: Option<String>,
    pub owner_display_name: Option<String>,
    pub extra: Option<String>,
    pub dag_display_name: Option<String>,
    pub task_display_name: Option<String>,
    pub team_name: Option<String>,
}

#[derive(Debug, Serialize)]
pub struct EventLogCollection {
    pub event_logs: Vec<EventLog>,
    pub total_entries: i64,
    pub total_entries_limit: Option<i64>,
    pub next_cursor: Option<String>,
    pub previous_cursor: Option<String>,
}

impl ImportError {
    pub fn to_json(&self) -> String {
        serde_json::to_string(self).expect("ImportError always serialises")
    }
}

impl EventLog {
    pub fn to_json(&self) -> String {
        serde_json::to_string(self).expect("EventLog always serialises")
    }
}

impl ImportErrorCollection {
    pub fn to_json(&self) -> String {
        serde_json::to_string(self).expect("ImportErrorCollection always serialises")
    }
}

impl EventLogCollection {
    pub fn to_json(&self) -> String {
        serde_json::to_string(self).expect("EventLogCollection always serialises")
    }
}

/// Query errors of the two routes, with the bodies the original answers
/// (`common/parameters/sort.py:68-106`, pydantic 422 for `limit`/`offset`).
#[derive(Debug, PartialEq, Eq)]
pub enum QueryError {
    /// 400: the ordering field is not in the allow-list.
    Disallowed(String),
    /// 400: more than 10 `order_by` terms.
    TooMany(Vec<String>),
    /// 400 raised by the route itself (`routes/public/event_logs.py:222-223`).
    BadRequest(String),
    /// 422 for a required query parameter the request omitted (`input: null`).
    Missing(&'static str),
    /// 422 in the pydantic shape.
    Invalid {
        field: &'static str,
        input: String,
        message: String,
        kind: &'static str,
        /// Serialized `ctx` object body, e.g. `"ge":0`, when pydantic emits one.
        ctx: Option<String>,
    },
}

impl QueryError {
    pub fn body(&self) -> String {
        match self {
            QueryError::Disallowed(name) => detail(&format!(
                "Ordering with '{name}' is disallowed or the attribute does not exist on the model"
            )),
            QueryError::TooMany(values) => detail(&format!(
                "Ordering with more than {MAX_ORDER_BY} parameters is not allowed. Provided: {}",
                python_list(values)
            )),
            QueryError::BadRequest(message) => detail(message),
            QueryError::Missing(field) => format!(
                r#"{{"detail":[{{"type":"missing","loc":["query","{field}"],"msg":"Field required","input":null}}]}}"#
            ),
            QueryError::Invalid {
                field,
                input,
                message,
                kind,
                ctx,
            } => {
                let ctx = match ctx {
                    Some(ctx) => format!(r#","ctx":{{{ctx}}}"#),
                    None => String::new(),
                };
                format!(
                    r#"{{"detail":[{{"type":"{kind}","loc":["query","{field}"],"msg":"{message}","input":{}{ctx}}}]}}"#,
                    json_string(input)
                )
            }
        }
    }

    pub fn status(&self) -> u16 {
        match self {
            QueryError::Disallowed(_) | QueryError::TooMany(_) | QueryError::BadRequest(_) => 400,
            QueryError::Missing(_) | QueryError::Invalid { .. } => 422,
        }
    }
}

/// `limit`/`offset` plus the resolved ordering. `order` holds `(column, descending)` with the
/// primary key always last, as `SortParam` appends it (`common/parameters/sort.py:112-117`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ListParams {
    pub limit: i64,
    pub offset: i64,
    pub order: Vec<(&'static str, bool)>,
}

/// `GET /api/v2/importErrors` parameters: pagination/order plus the four 3.4.1 filters.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ImportErrorParams {
    pub limit: i64,
    pub offset: i64,
    pub order: Vec<(&'static str, bool)>,
    /// `filename_pattern` substring (`~` aliased to `%`), pipe-separated OR terms.
    pub filename_pattern: Option<String>,
    /// `filename_prefix_pattern` range prefix (`~` aliased to empty), pipe-separated OR terms.
    pub filename_prefix_pattern: Option<String>,
    pub filename: Option<String>,
    pub bundle_name: Option<String>,
}

/// The rows a caller may read: `PermittedEventLogFilter` (`core_api/security.py`) and the per-file
/// rule of `routes/public/import_error.py:168-323`.
#[derive(Debug, Clone, Copy)]
pub struct ReadScope<'a> {
    /// The readable Dag ids; `None` is the global `DAGs` read.
    pub dag_ids: Option<&'a HashSet<String>>,
    /// Rows that belong to no Dag (`All Audit Logs`, `All Import Errors`).
    pub without_dag: bool,
}

impl ReadScope<'_> {
    /// For a caller the route already proved reads everything.
    pub const ALL: ReadScope<'static> = ReadScope {
        dag_ids: None,
        without_dag: true,
    };

    fn ids(&self) -> Option<Vec<String>> {
        self.dag_ids.map(|ids| ids.iter().cloned().collect())
    }
}

/// One resolved `GET /eventLogs` filter. Values are validated at parse time, so building the query
/// only picks placeholders. Order follows the route's `filters=[...]`
/// (`routes/public/event_logs.py:234-264`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum LogFilter {
    /// `PermittedEventLogFilter`: the readable Dags (`None` is every Dag) plus the rows without one.
    Readable {
        dag_ids: Option<Vec<String>>,
        without_dag: bool,
    },
    /// `FilterParam` EQUAL on a text column (`common/parameters/filter.py:148-149`).
    Equal(&'static str, String),
    /// EQUAL on an `integer` column.
    Int(&'static str, i64),
    /// EQUAL on `log.task_instance_id`.
    Uuid(String),
    /// `in_` (`common/parameters/filter.py:134-135`).
    In(&'static str, Vec<String>),
    /// `notin_` (`common/parameters/filter.py:136-137`).
    NotIn(&'static str, Vec<String>),
    /// `LESS_THAN` on `log.dttm`.
    Before(DateTime<Utc>),
    /// `GREATER_THAN` on `log.dttm`.
    After(DateTime<Utc>),
    /// `_SearchParam`: `ILIKE '%term%'`, one predicate per pipe-separated term, OR-joined
    /// (`common/parameters/search.py:177-187`).
    Search(&'static str, Vec<String>),
    /// `_PrefixSearchParam`: case-sensitive range plus prefix equality
    /// (`common/parameters/search.py:199-219`).
    Prefix(&'static str, Vec<String>),
    /// `region_id`/`region_index` over the whole `task_instance` table, not only live attempts
    /// (`routes/public/event_logs.py:224-230`).
    Region { id: String, index: Option<i64> },
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct EventLogParams {
    pub limit: i64,
    pub offset: i64,
    pub order: Vec<(&'static str, bool)>,
    /// `and`-joined after [`EVENT_LOG_WHERE`].
    pub filters: Vec<LogFilter>,
    /// `Some` when the request carries `cursor` (empty string included).
    pub(crate) cursor: Option<PreparedCursor>,
}

pub fn parse_import_error_params(query: &str) -> Result<ImportErrorParams, QueryError> {
    let mut filename_pattern = None;
    let mut filename_prefix_pattern = None;
    let mut filename = None;
    let mut bundle_name = None;
    let list = parse(query, IMPORT_ERROR_ORDER, IMPORT_ERROR_PK, |key, value| {
        match key {
            "filename_pattern" => {
                filename_pattern = Some(if value == "~" {
                    "%".to_string()
                } else {
                    value.to_string()
                });
            }
            "filename_prefix_pattern" => {
                filename_prefix_pattern = Some(if value == "~" {
                    String::new()
                } else {
                    value.to_string()
                });
            }
            "filename" => filename = (!value.is_empty()).then(|| value.to_string()),
            "bundle_name" => bundle_name = (!value.is_empty()).then(|| value.to_string()),
            _ => {}
        }
        Ok(())
    })?;
    Ok(ImportErrorParams {
        limit: list.limit,
        offset: list.offset,
        order: list.order,
        filename_pattern,
        filename_prefix_pattern,
        filename,
        bundle_name,
    })
}

pub fn parse_event_log_params(query: &str) -> Result<EventLogParams, QueryError> {
    let mut filters = EventLogQuery::default();
    let params = parse(query, EVENT_LOG_ORDER, EVENT_LOG_PK, |key, value| {
        filters.push(key, value)
    })?;
    let raw_cursor = filters.cursor.clone();
    let filters = filters.finish()?;
    let cursor = match raw_cursor {
        None => None,
        Some(raw) => {
            if params
                .order
                .iter()
                .any(|(column, _)| *column == r#"l."extra""#)
            {
                return Err(QueryError::BadRequest(
                    "Sorting by `extra` is not supported with cursor pagination".to_string(),
                ));
            }
            let columns = event_log_sort_columns(&params.order);
            Some(
                cursor::prepare_cursor(&raw, &columns)
                    .map_err(|error| QueryError::BadRequest(error.message().to_string()))?,
            )
        }
    };
    Ok(EventLogParams {
        limit: params.limit,
        offset: params.offset,
        order: params.order,
        filters,
        cursor,
    })
}

/// Accumulator for the aliased and repeated query parameters; `push` is called per pair.
#[derive(Default)]
struct EventLogQuery {
    filters: Vec<LogFilter>,
    excluded_events: Vec<String>,
    included_events: Vec<String>,
    teams: Vec<String>,
    region_id: Option<String>,
    region_index: Option<i64>,
    cursor: Option<String>,
}

impl EventLogQuery {
    fn push(&mut self, key: &str, value: &str) -> Result<(), QueryError> {
        match key {
            "dag_id" => self.text("dag_id", value),
            "task_id" => self.text("task_id", value),
            "task_instance_id" => self
                .filters
                .push(LogFilter::Uuid(parse_uuid("task_instance_id", value)?)),
            "run_id" => self.text("run_id", value),
            "map_index" => self.filters.push(LogFilter::Int(
                "map_index",
                parse_column_int("map_index", value)?,
            )),
            "try_number" => self.filters.push(LogFilter::Int(
                "try_number",
                parse_column_int("try_number", value)?,
            )),
            "owner" => self.text("owner", value),
            "event" => self.text("event", value),
            "excluded_events" => self.excluded_events.push(value.to_string()),
            "included_events" => self.included_events.push(value.to_string()),
            "before" => self
                .filters
                .push(LogFilter::Before(parse_datetime("before", value)?)),
            "after" => self
                .filters
                .push(LogFilter::After(parse_datetime("after", value)?)),
            "teams" => self.teams.push(value.to_string()),
            "region_id" => self.region_id = Some(parse_uuid("region_id", value)?),
            "region_index" => self.region_index = Some(parse_region_index(value)?),
            "cursor" => self.cursor = Some(value.to_string()),
            _ => self.pattern(key, value),
        }
        Ok(())
    }

    /// `FilterParam` skips an empty string (`common/parameters/filter.py:128-129`).
    fn text(&mut self, column: &'static str, value: &str) {
        if !value.is_empty() {
            self.filters
                .push(LogFilter::Equal(column, value.to_string()));
        }
    }

    fn pattern(&mut self, key: &str, value: &str) {
        let (column, search) = match key {
            "dag_id_pattern" => ("dag_id", true),
            "task_id_pattern" => ("task_id", true),
            "run_id_pattern" => ("run_id", true),
            "owner_pattern" => ("owner", true),
            "owner_display_name_pattern" => ("owner_display_name", true),
            "event_pattern" => ("event", true),
            "dag_id_prefix_pattern" => ("dag_id", false),
            "task_id_prefix_pattern" => ("task_id", false),
            "run_id_prefix_pattern" => ("run_id", false),
            "owner_prefix_pattern" => ("owner", false),
            "owner_display_name_prefix_pattern" => ("owner_display_name", false),
            "event_prefix_pattern" => ("event", false),
            _ => return,
        };
        // `transform_aliases`: `~` is the match-all alias, spelled per family
        // (`common/parameters/search.py:129-132,189-192`).
        let value = match (value, search) {
            ("~", true) => "%",
            ("~", false) => "",
            (value, _) => value,
        };
        let terms = split_terms(value);
        self.filters.push(if search {
            LogFilter::Search(column, terms)
        } else {
            LogFilter::Prefix(column, terms)
        });
    }

    fn finish(self) -> Result<Vec<LogFilter>, QueryError> {
        if self.region_index.is_some() && self.region_id.is_none() {
            return Err(QueryError::BadRequest(
                "region_index requires region_id".to_string(),
            ));
        }
        let mut filters = self.filters;
        if !self.excluded_events.is_empty() {
            filters.push(LogFilter::NotIn("event", self.excluded_events));
        }
        if !self.included_events.is_empty() {
            filters.push(LogFilter::In("event", self.included_events));
        }
        if !self.teams.is_empty() {
            filters.push(LogFilter::In("team_name", self.teams));
        }
        if let Some(id) = self.region_id {
            filters.push(LogFilter::Region {
                id,
                index: self.region_index,
            });
        }
        Ok(filters)
    }
}

/// FastAPI query parsing: unknown parameters are ignored, `limit` is clamped to 100, negatives are
/// 422 and `order_by` is a repeatable parameter (`?order_by=a&order_by=-b`), never comma-separated.
pub(crate) fn parse(
    query: &str,
    allowed: &[(&str, &'static str)],
    pk: &'static str,
    mut extra: impl FnMut(&str, &str) -> Result<(), QueryError>,
) -> Result<ListParams, QueryError> {
    let mut limit = FALLBACK_PAGE_LIMIT;
    let mut offset = 0;
    let mut requested: Vec<String> = Vec::new();
    for pair in query.split('&').filter(|pair| !pair.is_empty()) {
        let (raw_key, raw_value) = pair.split_once('=').unwrap_or((pair, ""));
        let key = percent_decode(raw_key);
        let value = percent_decode(raw_value);
        match key.as_str() {
            "limit" => {
                limit = parse_non_negative("limit", &value)?.min(MAX_PAGE_LIMIT as i128) as i64
            }
            "offset" => offset = parse_non_negative("offset", &value)?.min(i64::MAX as i128) as i64,
            "order_by" => requested.push(value),
            _ => extra(&key, &value)?,
        }
    }

    // The length check runs before any attribute is resolved (`sort.py:68-72`).
    if requested.len() > MAX_ORDER_BY {
        return Err(QueryError::TooMany(requested));
    }
    let mut order = Vec::with_capacity(requested.len() + 1);
    for raw in &requested {
        let name = raw.trim_start_matches('-');
        let column = allowed
            .iter()
            .find(|(alias, _)| *alias == name)
            .map(|(_, column)| *column)
            .ok_or_else(|| QueryError::Disallowed(name.to_string()))?;
        order.push((column, raw.starts_with('-')));
    }
    if !order.iter().any(|(column, _)| *column == pk) {
        let descending = requested.first().is_some_and(|raw| raw.starts_with('-'));
        order.push((pk, descending));
    }

    Ok(ListParams {
        limit,
        offset,
        order,
    })
}

/// Python integers have no width: `limit=18446744073709551616` is parsed and clamped to 100, while
/// `limit=-9223372036854775808` is a valid integer that fails `ge=0`.
pub(crate) fn parse_non_negative(field: &'static str, value: &str) -> Result<i128, QueryError> {
    let parsed = parse_int(field, value)?;
    if parsed < 0 {
        return Err(QueryError::Invalid {
            field,
            input: value.to_string(),
            message: "Input should be greater than or equal to 0".to_string(),
            kind: "greater_than_equal",
            ctx: Some(r#""ge":0"#.to_string()),
        });
    }
    Ok(parsed)
}

/// pydantic's lax `int`: surrounding whitespace, one optional sign, any width. Values beyond `i128`
/// saturate, which is enough because no column holds them.
fn parse_int(field: &'static str, value: &str) -> Result<i128, QueryError> {
    let text = value.trim();
    let digits = text
        .strip_prefix('-')
        .or_else(|| text.strip_prefix('+'))
        .unwrap_or(text);
    if !digits.is_empty() && digits.bytes().all(|byte| byte.is_ascii_digit()) {
        return Ok(text.parse::<i128>().unwrap_or(if text.starts_with('-') {
            i128::MIN
        } else {
            i128::MAX
        }));
    }
    Err(QueryError::Invalid {
        field,
        input: value.to_string(),
        message: "Input should be a valid integer, unable to parse string as an integer"
            .to_string(),
        kind: "int_parsing",
        ctx: None,
    })
}

/// `integer` columns are 32-bit: values that do not fit `i64` cannot match any row.
fn parse_column_int(field: &'static str, value: &str) -> Result<i64, QueryError> {
    let parsed = parse_int(field, value)?;
    Ok(i64::try_from(parsed).unwrap_or(if parsed < 0 { i64::MIN } else { i64::MAX }))
}

/// `region_index` is `Query(ge=-1)` (`routes/public/event_logs.py:210`).
fn parse_region_index(value: &str) -> Result<i64, QueryError> {
    let parsed = parse_int("region_index", value)?;
    if parsed < -1 {
        return Err(QueryError::Invalid {
            field: "region_index",
            input: value.to_string(),
            message: "Input should be greater than or equal to -1".to_string(),
            kind: "greater_than_equal",
            ctx: Some(r#""ge":-1"#.to_string()),
        });
    }
    Ok(i64::try_from(parsed).unwrap_or(i64::MAX))
}

/// pydantic lax `datetime`: RFC 3339, the space-separated forms and a bare date; an input without an
/// offset is read as UTC, like the metadata database stores it.
fn parse_datetime(field: &'static str, value: &str) -> Result<DateTime<Utc>, QueryError> {
    if let Ok(datetime) = DateTime::parse_from_rfc3339(value) {
        return Ok(datetime.with_timezone(&Utc));
    }
    for format in ["%Y-%m-%dT%H:%M:%S%.f", "%Y-%m-%d %H:%M:%S%.f"] {
        if let Ok(naive) = NaiveDateTime::parse_from_str(value, format) {
            return Ok(Utc.from_utc_datetime(&naive));
        }
    }
    if let Ok(date) = NaiveDate::parse_from_str(value, "%Y-%m-%d")
        && let Some(naive) = date.and_hms_opt(0, 0, 0)
    {
        return Ok(Utc.from_utc_datetime(&naive));
    }
    // shortcut: only the two most common pydantic reasons are reproduced; out-of-range fields and
    // bad separators answer "invalid character in year".
    let error = if value.len() < 10 {
        "input is too short"
    } else {
        "invalid character in year"
    };
    Err(QueryError::Invalid {
        field,
        input: value.to_string(),
        message: format!("Input should be a valid datetime or date, {error}"),
        kind: "datetime_from_date_parsing",
        ctx: Some(format!(r#""error":"{error}""#)),
    })
}

/// pydantic `UUID`: optional `urn:uuid:` prefix, optional braces, grouped or simple form. The
/// canonical lowercase string is what the `uuid` column compares against.
fn parse_uuid(field: &'static str, value: &str) -> Result<String, QueryError> {
    let invalid = |error: String| QueryError::Invalid {
        field,
        input: value.to_string(),
        message: format!("Input should be a valid UUID, {error}"),
        kind: "uuid_parsing",
        ctx: Some(format!(r#""error":{}"#, json_string(&error))),
    };

    let mut body = value.strip_prefix("urn:uuid:").unwrap_or(value);
    if body.len() >= 2 && body.starts_with('{') && body.ends_with('}') {
        body = &body[1..body.len() - 1];
    }

    let groups: Vec<&str> = body.split('-').collect();
    let mut digits = String::with_capacity(32);
    if groups.len() == 1 {
        if body.len() != 32 {
            return Err(invalid(format!(
                "invalid length: expected length 32 for simple format, found {}",
                body.len()
            )));
        }
        digits.push_str(body);
    } else {
        if groups.len() != 5 {
            return Err(invalid(format!(
                "invalid group count: expected 5, found {}",
                groups.len()
            )));
        }
        for (index, (group, expected)) in groups.iter().zip([8, 4, 4, 4, 12]).enumerate() {
            if group.len() != expected {
                return Err(invalid(format!(
                    "invalid group length in group {index}: expected {expected}, found {}",
                    group.len()
                )));
            }
            digits.push_str(group);
        }
    }
    if let Some((offset, found)) = digits
        .char_indices()
        .find(|(_, ch)| !ch.is_ascii_hexdigit())
    {
        return Err(invalid(format!(
            "invalid character: expected an optional prefix of `urn:uuid:` followed by \
             [0-9a-fA-F-], found `{found}` at {offset}"
        )));
    }

    Ok(format!(
        "{}-{}-{}-{}-{}",
        &digits[0..8],
        &digits[8..12],
        &digits[12..16],
        &digits[16..20],
        &digits[20..32]
    )
    .to_lowercase())
}

/// `|` joins alternatives; an all-empty split falls back to the whole value as one term
/// (`common/parameters/search.py:121-127`).
fn split_terms(value: &str) -> Vec<String> {
    if value.contains('|') {
        let terms: Vec<String> = value
            .split('|')
            .map(str::trim)
            .filter(|term| !term.is_empty())
            .map(str::to_string)
            .collect();
        if !terms.is_empty() {
            return terms;
        }
    }
    vec![value.to_string()]
}

/// A `where` fragment with placeholders numbered from `$1`, plus the values they stand for.
#[derive(Default)]
struct Where {
    /// The placeholder number before the first bind (0 means `$1`).
    base: usize,
    clauses: Vec<String>,
    binds: Vec<Bind>,
}

impl Where {
    fn starting_at(base: usize) -> Self {
        Self {
            base,
            ..Self::default()
        }
    }

    fn bind(&mut self, bind: Bind) -> String {
        self.binds.push(bind);
        format!("${}", self.base + self.binds.len())
    }

    fn clause(&mut self, clause: String) {
        self.clauses.push(clause);
    }

    fn finish(self) -> (String, Vec<Bind>) {
        let sql = self
            .clauses
            .iter()
            .map(|clause| format!(" and {clause}"))
            .collect::<String>();
        (sql, self.binds)
    }
}

#[derive(Debug, Clone, PartialEq)]
enum Bind {
    Text(String),
    Int(i64),
    Timestamp(DateTime<Utc>),
    Texts(Vec<String>),
}

fn event_log_sort_kind(column: &'static str) -> SortKind {
    match column {
        r#"l."id""# => SortKind::Int,
        r#"l."dttm""# | r#"l."logical_date""# => SortKind::Timestamp,
        _ => SortKind::Text,
    }
}

fn event_log_sort_columns(order: &[(&'static str, bool)]) -> Vec<SortColumn> {
    order
        .iter()
        .map(|(column, desc)| SortColumn {
            column,
            desc: *desc,
            kind: event_log_sort_kind(column),
        })
        .collect()
}

fn event_log_cursor_clause(
    columns: &[SortColumn],
    prepared: &PreparedCursor,
    out: &mut Where,
) -> Result<(), String> {
    if prepared.values.is_empty() {
        return Ok(());
    }
    let predicate =
        cursor::keyset_predicate(columns, &prepared.values, prepared.backward, &mut |bind| {
            match bind {
                CursorBind::Int(value) => out.bind(Bind::Int(value)),
                CursorBind::Text(value) => out.bind(Bind::Text(value)),
                CursorBind::Timestamp(value) => out.bind(Bind::Timestamp(value)),
            }
        })
        .map_err(|error| error.message().to_string())?;
    out.clause(format!("({predicate})"));
    Ok(())
}

fn event_log_where(filters: &[LogFilter]) -> (String, Vec<Bind>) {
    let mut out = Where::default();
    for filter in filters {
        render_filter(filter, &mut out);
    }
    out.finish()
}

/// The caller's scope, `and`-joined so hidden rows leave the count and the pages alike.
fn scope_filter(scope: ReadScope<'_>) -> Option<LogFilter> {
    if scope.dag_ids.is_none() && scope.without_dag {
        return None;
    }
    Some(LogFilter::Readable {
        dag_ids: scope.ids(),
        without_dag: scope.without_dag,
    })
}

fn render_filter(filter: &LogFilter, out: &mut Where) {
    match filter {
        LogFilter::Equal(column, value) => {
            let placeholder = out.bind(Bind::Text(value.clone()));
            out.clause(format!("l.{column} = {placeholder}"));
        }
        LogFilter::Int(column, value) => {
            let placeholder = out.bind(Bind::Int(*value));
            out.clause(format!("l.{column} = {placeholder}"));
        }
        LogFilter::Uuid(value) => {
            let placeholder = out.bind(Bind::Text(value.clone()));
            out.clause(format!("l.task_instance_id = {placeholder}::uuid"));
        }
        LogFilter::In(column, values) => {
            let placeholder = out.bind(Bind::Texts(values.clone()));
            out.clause(format!("l.{column} = any({placeholder})"));
        }
        LogFilter::Readable {
            dag_ids,
            without_dag,
        } => {
            let readable = match dag_ids {
                Some(ids) => format!("l.dag_id = any({})", out.bind(Bind::Texts(ids.clone()))),
                None => "l.dag_id is not null".to_string(),
            };
            let mut clauses = vec![readable];
            if *without_dag {
                clauses.push("l.dag_id is null".to_string());
            }
            out.clause(or_group(clauses));
        }
        LogFilter::NotIn(column, values) => {
            let placeholder = out.bind(Bind::Texts(values.clone()));
            out.clause(format!("l.{column} <> all({placeholder})"));
        }
        LogFilter::Before(value) => {
            let placeholder = out.bind(Bind::Timestamp(*value));
            out.clause(format!("l.dttm < {placeholder}"));
        }
        LogFilter::After(value) => {
            let placeholder = out.bind(Bind::Timestamp(*value));
            out.clause(format!("l.dttm > {placeholder}"));
        }
        LogFilter::Search(column, terms) => {
            let mut clauses = Vec::with_capacity(terms.len());
            for term in terms {
                let placeholder = out.bind(Bind::Text(format!("%{term}%")));
                clauses.push(format!("l.{column} ilike {placeholder}"));
            }
            out.clause(or_group(clauses));
        }
        LogFilter::Prefix(column, terms) => {
            let clauses = terms
                .iter()
                .map(|term| prefix_clause(out, column, term))
                .collect();
            out.clause(or_group(clauses));
        }
        LogFilter::Region { id, index } => {
            let id = out.bind(Bind::Text(id.clone()));
            let mut sql = format!(
                "l.task_instance_id in (select ti.id from task_instance ti \
                 where ti.region_id = {id}::uuid"
            );
            if let Some(index) = index {
                let index = out.bind(Bind::Int(*index));
                sql.push_str(&format!(" and ti.region_index = {index}"));
            }
            sql.push(')');
            out.clause(sql);
        }
    }
}

fn or_group(clauses: Vec<String>) -> String {
    match clauses.len() {
        0 => "true".to_string(),
        1 => clauses.concat(),
        _ => format!("({})", clauses.join(" or ")),
    }
}

/// `_PrefixSearchParam._prefix_clause` (`common/parameters/search.py:214-219`): an index-friendly
/// range whose bounds stop at the last alphanumeric character, narrowed by an equality on the prefix.
fn prefix_clause(out: &mut Where, column: &str, term: &str) -> String {
    prefix_clause_on(out, &format!("l.{column}"), term)
}

fn prefix_clause_on(out: &mut Where, column: &str, term: &str) -> String {
    let lower = prefix_lower(term);
    if lower.is_empty() {
        return format!("{column} is not null");
    }
    let mut clauses = Vec::with_capacity(3);
    let placeholder = out.bind(Bind::Text(lower.clone()));
    clauses.push(format!("{column} >= {placeholder}"));
    if let Some(upper) = prefix_upper(term) {
        let placeholder = out.bind(Bind::Text(upper));
        clauses.push(format!("{column} < {placeholder}"));
    }
    let placeholder = out.bind(Bind::Text(lower.clone()));
    clauses.push(format!(
        "left({column}, {}) = {placeholder}",
        lower.chars().count()
    ));
    clauses.join(" and ")
}

/// `_prefix_lower_bound`: trailing non-alphanumeric characters never reach the range bound.
fn prefix_lower(term: &str) -> String {
    term.trim_end_matches(|ch: char| !ch.is_alphanumeric())
        .to_string()
}

/// `_prefix_range_upper`: bump the last alphanumeric character, dropping it when the bump leaves the
/// alphanumeric range; `None` means the range has no upper bound.
fn prefix_upper(term: &str) -> Option<String> {
    let mut text = term;
    loop {
        let stripped = text.trim_end_matches(|ch: char| !ch.is_alphanumeric());
        let last = stripped.chars().last()?;
        let head = &stripped[..stripped.len() - last.len_utf8()];
        if let Some(bumped) = char::from_u32(u32::from(last) + 1).filter(|ch| ch.is_alphanumeric())
        {
            return Some(format!("{head}{bumped}"));
        }
        text = head;
    }
}

fn apply_binds<'q>(
    mut query: sqlx::query::Query<'q, sqlx::Postgres, sqlx::postgres::PgArguments>,
    binds: &[Bind],
) -> sqlx::query::Query<'q, sqlx::Postgres, sqlx::postgres::PgArguments> {
    for bind in binds {
        query = match bind {
            Bind::Text(value) => query.bind(value.clone()),
            Bind::Int(value) => query.bind(*value),
            Bind::Timestamp(value) => query.bind(*value),
            Bind::Texts(values) => query.bind(values.clone()),
        };
    }
    query
}

pub(crate) fn percent_decode(value: &str) -> String {
    let bytes = value.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        match bytes[i] {
            b'%' if i + 2 < bytes.len() => {
                let hex = std::str::from_utf8(&bytes[i + 1..i + 3]).unwrap_or("");
                match u8::from_str_radix(hex, 16) {
                    Ok(byte) => {
                        out.push(byte);
                        i += 3;
                    }
                    Err(_) => {
                        out.push(bytes[i]);
                        i += 1;
                    }
                }
            }
            b'+' => {
                out.push(b' ');
                i += 1;
            }
            byte => {
                out.push(byte);
                i += 1;
            }
        }
    }
    String::from_utf8_lossy(&out).into_owned()
}

pub(crate) fn order_clause(order: &[(&'static str, bool)]) -> String {
    order
        .iter()
        .map(|(column, descending)| {
            format!("{column} {}", if *descending { "desc" } else { "asc" })
        })
        .collect::<Vec<_>>()
        .join(", ")
}

pub(crate) fn detail(message: &str) -> String {
    format!(r#"{{"detail":{}}}"#, json_string(message))
}

fn json_string(value: &str) -> String {
    serde_json::to_string(value).unwrap_or_else(|_| "\"\"".to_string())
}

/// `f"Provided: {order_by_values}"` prints the Python list repr (`sort.py:71`).
fn python_list(values: &[String]) -> String {
    let items: Vec<String> = values.iter().map(|value| python_str(value)).collect();
    format!("[{}]", items.join(", "))
}

/// Python `repr()` of a `str`: single quotes unless the value holds a `'` and no `"`.
fn python_str(value: &str) -> String {
    let quote = if value.contains('\'') && !value.contains('"') {
        '"'
    } else {
        '\''
    };
    let mut out = String::with_capacity(value.len() + 2);
    out.push(quote);
    for ch in value.chars() {
        match ch {
            '\\' => out.push_str("\\\\"),
            '\n' => out.push_str("\\n"),
            '\r' => out.push_str("\\r"),
            '\t' => out.push_str("\\t"),
            c if c == quote => {
                out.push('\\');
                out.push(c);
            }
            // shortcut: other control characters pass through; Python would escape them as \xNN.
            c => out.push(c),
        }
    }
    out.push(quote);
    out
}

/// pydantic emits `Z` for UTC and a six-digit fraction only when the microseconds are non-zero
/// (`2026-11-19T16:56:07.047160Z` in the live bodies).
fn isoformat_z(value: DateTime<Utc>) -> String {
    let base = value.format("%Y-%m-%dT%H:%M:%S").to_string();
    let micros = value.timestamp_subsec_micros();
    if micros == 0 {
        format!("{base}Z")
    } else {
        format!("{base}.{micros:06}Z")
    }
}

fn isoformat_z_opt(value: Option<DateTime<Utc>>) -> Option<String> {
    value.map(isoformat_z)
}

const FILE_TOKEN_SALT: &[u8] = b"itsdangerous";

fn base64_url(data: &[u8]) -> String {
    use base64::Engine;
    base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(data)
}

/// Template placeholder of `config_templates/config.yml`; the reference replaces it with a
/// generated key when it creates `airflow.cfg`, so a value still holding it is unset.
const SECRET_KEY_PLACEHOLDER: &str = "{SECRET_KEY}";

fn configured_secret(value: Option<String>) -> Option<String> {
    value
        .map(|value| value.trim().to_string())
        .filter(|value| !value.is_empty() && value != SECRET_KEY_PLACEHOLDER)
}

/// `get_mandatory_value("api", "secret_key")`: an unconfigured key is an error, never an empty
/// signing key (a token signed with the placeholder is forgeable by every reader of the template).
fn signing_secret() -> Result<String, sqlx::Error> {
    configured_secret(airflow_config::get("api", "secret_key"))
        .ok_or_else(|| sqlx::Error::Protocol("the [api] secret_key is not configured".to_string()))
}

/// itsdangerous `URLSafeSerializer(secret).dumps({"bundle_name", "relative_fileloc"})`: compact
/// JSON, zlib-compressed with a leading `.` when that saves more than one byte, then HMAC-SHA1
/// signed (`datamodels/import_error.py:38-44`, `itsdangerous/url_safe.py`).
fn file_token(secret: &str, bundle_name: Option<&str>, relative_fileloc: &str) -> String {
    use hmac::{Hmac, KeyInit, Mac};
    use sha1::{Digest, Sha1};
    use std::io::Write;

    #[derive(Serialize)]
    struct Payload<'a> {
        bundle_name: Option<&'a str>,
        relative_fileloc: &'a str,
    }
    let payload = serde_json::to_string(&Payload {
        bundle_name,
        relative_fileloc,
    })
    .expect("Payload always serialises");
    // shortcut: non-ASCII payloads are not `\uNNNN`-escaped like Python's json.dumps default.
    let mut encoder = flate2::write::ZlibEncoder::new(Vec::new(), flate2::Compression::default());
    encoder
        .write_all(payload.as_bytes())
        .expect("Vec writes cannot fail");
    let compressed = encoder.finish().expect("Vec writes cannot fail");
    let data = if compressed.len() < payload.len() - 1 {
        format!(".{}", base64_url(&compressed))
    } else {
        base64_url(payload.as_bytes())
    };

    let mut salt_hasher = Sha1::new();
    salt_hasher.update(FILE_TOKEN_SALT);
    salt_hasher.update(b"signer");
    salt_hasher.update(secret.as_bytes());
    let key = salt_hasher.finalize();

    let mut mac = Hmac::<Sha1>::new_from_slice(&key).expect("HMAC accepts any key length");
    mac.update(data.as_bytes());
    let signature = mac.finalize().into_bytes();

    format!("{data}.{}", base64_url(&signature))
}

async fn pool() -> Result<&'static PgPool, String> {
    airflow_db::pool()
        .await
        .ok_or_else(|| "database unavailable".to_string())
}

pub async fn import_errors(
    params: &ImportErrorParams,
    scope: ReadScope<'_>,
) -> Result<ImportErrorCollection, String> {
    let pool = pool().await?;
    list_import_errors(pool, params, scope)
        .await
        .map_err(|err| err.to_string())
}

/// `GET /eventLogs/{event_log_id}`; a row without `dttm` is the same 404.
pub async fn event_log(id: i32) -> Result<Option<EventLog>, String> {
    let pool = pool().await?;
    let sql = format!("{EVENT_LOG_SELECT} where l.id = $1 and l.dttm is not null");
    let row = sqlx::query(sqlx::AssertSqlSafe(sql))
        .bind(id)
        .fetch_optional(pool)
        .await
        .map_err(|err| err.to_string())?;
    row.as_ref()
        .map(event_log_from_row)
        .transpose()
        .map_err(|err| err.to_string())
}

/// Whether an `event_logs/{id}` row exists and its `dag_id` (`None` when absent), without the
/// `dttm IS NOT NULL` handler filter: the reference dependency authorizes against the raw row.
pub async fn event_log_row_dag_id(id: i32) -> Result<Option<Option<String>>, String> {
    let pool = pool().await?;
    let row = sqlx::query("select dag_id from log where id = $1")
        .bind(id)
        .fetch_optional(pool)
        .await
        .map_err(|err| err.to_string())?;
    row.map(|row| {
        row.try_get::<Option<String>, _>("dag_id")
            .map_err(|err| err.to_string())
    })
    .transpose()
}

/// `GET /importErrors/{import_error_id}`.
pub async fn import_error(id: i32) -> Result<Option<ImportError>, String> {
    let pool = pool().await?;
    let row = sqlx::query(
        "select id, \"timestamp\", filename, source_reference, bundle_name, stacktrace \
         from import_error where id = $1",
    )
    .bind(id)
    .fetch_optional(pool)
    .await
    .map_err(|err| err.to_string())?;
    let secret = signing_secret().map_err(|err| err.to_string())?;
    row.as_ref()
        .map(|row| import_error_from_row(row, &secret))
        .transpose()
        .map_err(|err| err.to_string())
}

/// The Dags whose file is the import error's file (the per-file auth of the single route).
pub async fn import_error_dag_ids(
    bundle_name: Option<&str>,
    filename: &str,
) -> Result<Vec<String>, String> {
    let pool = pool().await?;
    sqlx::query_scalar(
        "select dag_id from dag \
         where bundle_name is not distinct from $1 and relative_fileloc = $2",
    )
    .bind(bundle_name)
    .bind(filename)
    .fetch_all(pool)
    .await
    .map_err(|err| err.to_string())
}

pub async fn event_logs(
    params: &EventLogParams,
    scope: ReadScope<'_>,
) -> Result<EventLogCollection, String> {
    let pool = pool().await?;
    list_event_logs(pool, params, scope)
        .await
        .map_err(|err| err.to_string())
}

/// The Dags registered for the import error's file; a null bundle matches none, like the reference.
const IMPORT_ERROR_FILE_DAG: &str = "select 1 from dag d \
     where d.relative_fileloc = e.filename and d.bundle_name = e.bundle_name";

/// `$1` is the readable Dag ids (null reads every Dag), `$2` the read of files without a Dag.
fn import_error_where() -> String {
    format!(
        "where (exists ({IMPORT_ERROR_FILE_DAG} and ($1::text[] is null or d.dag_id = any($1))) \
         or ($2 and not exists ({IMPORT_ERROR_FILE_DAG})))"
    )
}

/// `apply_filters_to_select(... filters=[filename_pattern, filename_prefix_pattern, filename,
/// bundle_name])` (`routes/public/import_error.py:239-244`), bound after the two scope values.
fn import_error_filters(params: &ImportErrorParams) -> (String, Vec<Bind>) {
    let mut out = Where::starting_at(2);
    if let Some(pattern) = &params.filename_pattern {
        let mut clauses = Vec::new();
        for term in split_terms(pattern) {
            let placeholder = out.bind(Bind::Text(format!("%{term}%")));
            clauses.push(format!("e.filename ilike {placeholder}"));
        }
        out.clause(or_group(clauses));
    }
    if let Some(pattern) = &params.filename_prefix_pattern {
        let mut clauses = Vec::new();
        for term in split_terms(pattern) {
            clauses.push(prefix_clause_on(&mut out, "e.filename", &term));
        }
        out.clause(or_group(clauses));
    }
    if let Some(filename) = &params.filename {
        let placeholder = out.bind(Bind::Text(filename.clone()));
        out.clause(format!("e.filename = {placeholder}"));
    }
    if let Some(bundle_name) = &params.bundle_name {
        let placeholder = out.bind(Bind::Text(bundle_name.clone()));
        out.clause(format!("e.bundle_name = {placeholder}"));
    }
    out.finish()
}

/// The import errors the caller may see, ordered and paginated; the stacktrace is redacted when the
/// file also defines a Dag the caller cannot read (`routes/public/import_error.py:168-323`).
async fn list_import_errors(
    pool: &PgPool,
    params: &ImportErrorParams,
    scope: ReadScope<'_>,
) -> Result<ImportErrorCollection, sqlx::Error> {
    let readable = scope.ids();
    let (filter_sql, filter_binds) = import_error_filters(params);
    let where_sql = format!("{}{filter_sql}", import_error_where());
    let count_sql = format!("select count(*) from import_error e {where_sql}");
    let count_row = apply_binds(
        sqlx::query(sqlx::AssertSqlSafe(count_sql))
            .bind(&readable)
            .bind(scope.without_dag),
        &filter_binds,
    )
    .fetch_one(pool)
    .await?;
    let total_entries: i64 = count_row.try_get(0)?;

    // Ordering by `stacktrace` resolves to the redacted output column, so it reveals nothing.
    let limit_position = 3 + filter_binds.len();
    let offset_position = limit_position + 1;
    let sql = format!(
        r#"select e.id, e."timestamp", e.filename, e.source_reference, e.bundle_name,
                  case when exists ({IMPORT_ERROR_FILE_DAG} and not (d.dag_id = any($1)))
                       then '{REDACTED_STACKTRACE}' else e.stacktrace end as stacktrace
           from import_error e
           {where_sql}
           order by {}
           limit ${limit_position} offset ${offset_position}"#,
        order_clause(&params.order)
    );
    let rows_query = apply_binds(
        sqlx::query(sqlx::AssertSqlSafe(sql))
            .bind(&readable)
            .bind(scope.without_dag),
        &filter_binds,
    );
    let rows = rows_query
        .bind(params.limit)
        .bind(params.offset)
        .fetch_all(pool)
        .await?;

    // The original resolves the key with `get_mandatory_value` (`datamodels/dags.py:64`): an
    // unconfigured secret is an error, because the token would otherwise be forgeable.
    let secret = signing_secret()?;
    let mut import_errors = Vec::with_capacity(rows.len());
    for row in &rows {
        import_errors.push(import_error_from_row(row, &secret)?);
    }

    Ok(ImportErrorCollection {
        import_errors,
        total_entries,
    })
}

fn import_error_from_row(
    row: &sqlx::postgres::PgRow,
    secret: &str,
) -> Result<ImportError, sqlx::Error> {
    let filename: String = row.try_get("filename")?;
    let bundle_name: Option<String> = row.try_get("bundle_name")?;
    Ok(ImportError {
        id: row.try_get("id")?,
        timestamp: isoformat_z(row.try_get("timestamp")?),
        file_token: file_token(secret, bundle_name.as_deref(), &filename),
        filename,
        source_reference: row.try_get("source_reference")?,
        bundle_name,
        stacktrace: row.try_get("stacktrace")?,
    })
}

async fn list_event_logs(
    pool: &PgPool,
    params: &EventLogParams,
    scope: ReadScope<'_>,
) -> Result<EventLogCollection, sqlx::Error> {
    let mut filters = params.filters.clone();
    filters.extend(scope_filter(scope));

    if let Some(cursor) = &params.cursor {
        return list_event_logs_cursor(pool, params, cursor, &filters).await;
    }

    let (where_sql, binds) = event_log_where(&filters);

    let count_sql = format!("select count(*) from log l {EVENT_LOG_WHERE}{where_sql}");
    let total_entries: i64 = apply_binds(sqlx::query(sqlx::AssertSqlSafe(count_sql)), &binds)
        .fetch_one(pool)
        .await?
        .try_get(0)?;

    let sql = format!(
        "{EVENT_LOG_SELECT} {EVENT_LOG_WHERE}{where_sql} order by {} limit ${} offset ${}",
        order_clause(&params.order),
        binds.len() + 1,
        binds.len() + 2
    );
    let rows = apply_binds(sqlx::query(sqlx::AssertSqlSafe(sql)), &binds)
        .bind(params.limit)
        .bind(params.offset)
        .fetch_all(pool)
        .await?;

    let mut event_logs = Vec::with_capacity(rows.len());
    for row in &rows {
        event_logs.push(event_log_from_row(row)?);
    }

    Ok(EventLogCollection {
        event_logs,
        total_entries,
        total_entries_limit: None,
        next_cursor: None,
        previous_cursor: None,
    })
}

async fn list_event_logs_cursor(
    pool: &PgPool,
    params: &EventLogParams,
    prepared: &PreparedCursor,
    filters: &[LogFilter],
) -> Result<EventLogCollection, sqlx::Error> {
    let (where_sql, binds) = event_log_where(filters);
    let count_sql = format!(
        "select count(*) from (select l.id from log l {EVENT_LOG_WHERE}{where_sql} \
         limit {EXACT_COUNT_LIMIT}) bounded"
    );
    let total_entries: i64 = apply_binds(sqlx::query(sqlx::AssertSqlSafe(count_sql)), &binds)
        .fetch_one(pool)
        .await?
        .try_get(0)?;

    let columns = event_log_sort_columns(&params.order);
    let mut out = Where::default();
    for filter in filters {
        render_filter(filter, &mut out);
    }
    event_log_cursor_clause(&columns, prepared, &mut out).map_err(sqlx::Error::Protocol)?;
    let page_limit = params.limit;
    let limit_placeholder = out.bind(Bind::Int(page_limit + 1));
    let (where_sql, binds) = out.finish();
    let sql = format!(
        "{EVENT_LOG_SELECT} {EVENT_LOG_WHERE}{where_sql} order by {} limit {limit_placeholder}",
        cursor::order_sql(&columns, prepared.backward)
    );
    let rows = apply_binds(sqlx::query(sqlx::AssertSqlSafe(sql)), &binds)
        .fetch_all(pool)
        .await?;

    let mut page = rows;
    let has_more = page.len() as i64 > page_limit;
    page.truncate(page_limit.max(0) as usize);
    let (has_prev, has_next) = if prepared.backward {
        page.reverse();
        (has_more, true)
    } else {
        (prepared.raw_non_empty, has_more)
    };

    let next_cursor = if has_next && !page.is_empty() {
        let values = event_log_cursor_values(page.last().expect("non-empty page"), &columns)?;
        Some(cursor::encode_cursor(&values))
    } else {
        None
    };
    let previous_cursor = if has_prev && !page.is_empty() {
        let values = event_log_cursor_values(page.first().expect("non-empty page"), &columns)?;
        Some(cursor::make_backward_cursor(&cursor::encode_cursor(
            &values,
        )))
    } else {
        None
    };

    let mut event_logs = Vec::with_capacity(page.len());
    for row in &page {
        event_logs.push(event_log_from_row(row)?);
    }

    Ok(EventLogCollection {
        event_logs,
        total_entries,
        total_entries_limit: Some(EXACT_COUNT_LIMIT),
        next_cursor,
        previous_cursor,
    })
}

fn event_log_cursor_values(
    row: &sqlx::postgres::PgRow,
    columns: &[SortColumn],
) -> Result<Vec<CursorValue>, sqlx::Error> {
    let mut values = Vec::with_capacity(columns.len());
    for column in columns {
        let value = match column.column {
            r#"l."id""# => CursorValue::Int(row.try_get::<i32, _>("id")? as i128),
            r#"l."dttm""# => CursorValue::Timestamp(row.try_get("dttm")?),
            r#"l."dag_id""# => CursorValue::text(row.try_get("dag_id")?),
            r#"l."task_id""# => CursorValue::text(row.try_get("task_id")?),
            r#"l."run_id""# => CursorValue::text(row.try_get("run_id")?),
            r#"l."event""# => CursorValue::Str(row.try_get("event")?),
            r#"l."logical_date""# => CursorValue::timestamp(row.try_get("logical_date")?),
            r#"l."owner""# => CursorValue::text(row.try_get("owner")?),
            r#"l."owner_display_name""# => {
                CursorValue::text(row.try_get("raw_owner_display_name")?)
            }
            r#"l."extra""# => CursorValue::text(row.try_get("extra")?),
            other => {
                return Err(sqlx::Error::Protocol(format!(
                    "unknown event-log cursor column: {other}"
                )));
            }
        };
        values.push(value);
    }
    Ok(values)
}

fn event_log_from_row(row: &sqlx::postgres::PgRow) -> Result<EventLog, sqlx::Error> {
    Ok(EventLog {
        id: row.try_get("id")?,
        dttm: isoformat_z(row.try_get("dttm")?),
        task_instance_id: row.try_get("task_instance_id")?,
        dag_id: row.try_get("dag_id")?,
        task_id: row.try_get("task_id")?,
        run_id: row.try_get("run_id")?,
        map_index: row.try_get("map_index")?,
        try_number: row.try_get("try_number")?,
        event: row.try_get("event")?,
        logical_date: isoformat_z_opt(row.try_get("logical_date")?),
        owner: row.try_get("owner")?,
        owner_display_name: row.try_get("owner_display_name")?,
        extra: row.try_get("extra")?,
        dag_display_name: row.try_get("dag_display_name")?,
        // shortcut: legacy rows with a NULL `task_instance_id` fall back to the coordinate join
        // (`models/log.py:39-59`); only the direct attempt join is ported here.
        task_display_name: row.try_get("task_display_name")?,
        team_name: row.try_get("team_name")?,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn import_error_envelope_key_order_matches_the_api() {
        assert_eq!(
            ImportErrorCollection {
                import_errors: Vec::new(),
                total_entries: 0,
            }
            .to_json(),
            r#"{"import_errors":[],"total_entries":0}"#
        );
    }

    #[test]
    fn event_log_envelope_key_order_matches_the_api() {
        assert_eq!(
            EventLogCollection {
                event_logs: Vec::new(),
                total_entries: 0,
                total_entries_limit: None,
                next_cursor: None,
                previous_cursor: None,
            }
            .to_json(),
            r#"{"event_logs":[],"total_entries":0,"total_entries_limit":null,"next_cursor":null,"previous_cursor":null}"#
        );
    }

    #[test]
    fn import_error_item_key_order_matches_the_datamodel() {
        let item = ImportError {
            id: 1,
            timestamp: "2026-11-19T16:56:07Z".into(),
            filename: "dags/a.py".into(),
            source_reference: None,
            bundle_name: Some("example_dags".into()),
            stacktrace: "boom".into(),
            file_token: "token".into(),
        };
        assert_eq!(
            serde_json::to_string(&item).expect("serialises"),
            r#"{"import_error_id":1,"timestamp":"2026-11-19T16:56:07Z","filename":"dags/a.py","source_reference":null,"bundle_name":"example_dags","stack_trace":"boom","file_token":"token"}"#
        );
    }

    #[test]
    fn event_log_item_key_order_matches_the_datamodel() {
        let item = EventLog {
            id: 7,
            dttm: "2026-11-19T16:56:07.047160Z".into(),
            task_instance_id: None,
            dag_id: None,
            task_id: None,
            run_id: None,
            map_index: None,
            try_number: None,
            event: "import_error".into(),
            logical_date: None,
            owner: None,
            owner_display_name: None,
            extra: None,
            dag_display_name: None,
            task_display_name: None,
            team_name: None,
        };
        assert_eq!(
            serde_json::to_string(&item).expect("serialises"),
            r#"{"event_log_id":7,"when":"2026-11-19T16:56:07.047160Z","task_instance_id":null,"dag_id":null,"task_id":null,"run_id":null,"map_index":null,"try_number":null,"event":"import_error","logical_date":null,"owner":null,"owner_display_name":null,"extra":null,"dag_display_name":null,"task_display_name":null,"team_name":null}"#
        );
    }

    #[test]
    fn params_follow_fastapi_defaults() {
        let params = parse_import_error_params("").expect("defaults");
        assert_eq!(params.limit, 50);
        assert_eq!(params.offset, 0);
        assert_eq!(params.order, vec![(IMPORT_ERROR_PK, false)]);

        let params = parse_import_error_params("limit=500&offset=3").expect("clamped");
        assert_eq!(params.limit, 100);
        assert_eq!(params.offset, 3);
    }

    #[test]
    fn limit_zero_yields_zero_rows_and_huge_values_are_clamped() {
        assert_eq!(parse_import_error_params("limit=0").expect("ok").limit, 0);
        assert_eq!(
            parse_import_error_params("limit=18446744073709551616")
                .expect("ok")
                .limit,
            100
        );
    }

    #[test]
    fn negative_limit_and_offset_are_a_pydantic_422() {
        for (query, field) in [("limit=-1", "limit"), ("offset=-1", "offset")] {
            let err = parse_event_log_params(query).expect_err("invalid");
            assert_eq!(err.status(), 422);
            assert_eq!(
                err.body(),
                format!(
                    r#"{{"detail":[{{"type":"greater_than_equal","loc":["query","{field}"],"msg":"Input should be greater than or equal to 0","input":"-1","ctx":{{"ge":0}}}}]}}"#
                )
            );
        }

        let err = parse_import_error_params("limit=abc").expect_err("invalid");
        assert_eq!(err.status(), 422);
        assert_eq!(
            err.body(),
            r#"{"detail":[{"type":"int_parsing","loc":["query","limit"],"msg":"Input should be a valid integer, unable to parse string as an integer","input":"abc"}]}"#
        );
    }

    #[test]
    fn unknown_parameters_are_ignored() {
        let params = parse_import_error_params("fields=0&limit=1&limit=2").expect("ok");
        assert_eq!(params.limit, 2);
        assert_eq!(
            parse_event_log_params("limit=1&task_id=x&bogus=nope")
                .expect("ok")
                .limit,
            1
        );
    }

    #[test]
    fn event_log_scope_hides_other_dags_and_rows_without_a_dag() {
        let sql = |scope| {
            let filters: Vec<_> = scope_filter(scope).into_iter().collect();
            event_log_where(&filters)
        };
        let none = HashSet::new();
        let one = HashSet::from(["a".to_string()]);

        assert_eq!(sql(ReadScope::ALL), (String::new(), Vec::new()));
        assert_eq!(
            sql(ReadScope {
                dag_ids: Some(&one),
                without_dag: false
            }),
            (
                " and l.dag_id = any($1)".to_string(),
                vec![Bind::Texts(vec!["a".into()])]
            )
        );
        assert_eq!(
            sql(ReadScope {
                dag_ids: Some(&one),
                without_dag: true
            })
            .0,
            " and (l.dag_id = any($1) or l.dag_id is null)"
        );
        // No grant at all still filters: an empty list matches nothing.
        assert_eq!(
            sql(ReadScope {
                dag_ids: Some(&none),
                without_dag: false
            }),
            (
                " and l.dag_id = any($1)".to_string(),
                vec![Bind::Texts(Vec::new())]
            )
        );
        // The global `DAGs` read does not include the rows without a Dag.
        assert_eq!(
            sql(ReadScope {
                dag_ids: None,
                without_dag: false
            })
            .0,
            " and l.dag_id is not null"
        );
    }

    fn filters(query: &str) -> Vec<LogFilter> {
        parse_event_log_params(query).expect("parses").filters
    }

    #[test]
    fn exact_filters_match_the_route() {
        assert_eq!(
            filters("dag_id=d&task_id=t&run_id=r&map_index=3&try_number=2&owner=o&event=e"),
            vec![
                LogFilter::Equal("dag_id", "d".into()),
                LogFilter::Equal("task_id", "t".into()),
                LogFilter::Equal("run_id", "r".into()),
                LogFilter::Int("map_index", 3),
                LogFilter::Int("try_number", 2),
                LogFilter::Equal("owner", "o".into()),
                LogFilter::Equal("event", "e".into()),
            ]
        );
        assert_eq!(
            filters("dag_id=a%20b"),
            vec![LogFilter::Equal("dag_id", "a b".into())]
        );
        // `FilterParam` skips an empty string; the typed parameters reject it.
        assert_eq!(filters("dag_id=&task_id=&run_id=&owner=&event="), vec![]);
        assert_eq!(
            filters("map_index=-1"),
            vec![LogFilter::Int("map_index", -1)]
        );
    }

    #[test]
    fn typed_parameters_answer_a_pydantic_422() {
        for (query, field, kind) in [
            ("task_instance_id=", "task_instance_id", "uuid_parsing"),
            ("map_index=", "map_index", "int_parsing"),
            ("try_number=abc", "try_number", "int_parsing"),
            ("before=", "before", "datetime_from_date_parsing"),
            ("region_id=nope", "region_id", "uuid_parsing"),
        ] {
            let err = parse_event_log_params(query).expect_err("invalid");
            assert_eq!(err.status(), 422);
            assert!(
                err.body()
                    .contains(&format!(r#""loc":["query","{field}"]"#)),
                "{}",
                err.body()
            );
            assert!(
                err.body().contains(&format!(r#""type":"{kind}""#)),
                "{}",
                err.body()
            );
        }

        let err = parse_event_log_params("region_index=-2").expect_err("invalid");
        assert_eq!(
            err.body(),
            r#"{"detail":[{"type":"greater_than_equal","loc":["query","region_index"],"msg":"Input should be greater than or equal to -1","input":"-2","ctx":{"ge":-1}}]}"#
        );
    }

    #[test]
    fn task_instance_id_is_normalized_to_the_canonical_form() {
        for value in [
            "01890b7c-1f5c-7a0b-8e5f-2c3d4e5f6a7b",
            "01890B7C-1F5C-7A0B-8E5F-2C3D4E5F6A7B",
            "01890b7c1f5c7a0b8e5f2c3d4e5f6a7b",
            "{01890b7c-1f5c-7a0b-8e5f-2c3d4e5f6a7b}",
            "urn:uuid:01890b7c-1f5c-7a0b-8e5f-2c3d4e5f6a7b",
        ] {
            assert_eq!(
                filters(&format!("task_instance_id={value}")),
                vec![LogFilter::Uuid(
                    "01890b7c-1f5c-7a0b-8e5f-2c3d4e5f6a7b".into()
                )]
            );
        }
    }

    #[test]
    fn lists_become_any_all_and_the_region_subquery() {
        assert_eq!(
            filters("excluded_events=a&excluded_events=b&included_events=c&teams=t&teams=u"),
            vec![
                LogFilter::NotIn("event", vec!["a".into(), "b".into()]),
                LogFilter::In("event", vec!["c".into()]),
                LogFilter::In("team_name", vec!["t".into(), "u".into()]),
            ]
        );

        let params =
            parse_event_log_params("region_id=01890b7c-1f5c-7a0b-8e5f-2c3d4e5f6a7b&region_index=2")
                .expect("ok");
        let (sql, binds) = event_log_where(&params.filters);
        assert_eq!(
            sql,
            " and l.task_instance_id in (select ti.id from task_instance ti where ti.region_id = $1::uuid and ti.region_index = $2)"
        );
        assert_eq!(
            binds,
            vec![
                Bind::Text("01890b7c-1f5c-7a0b-8e5f-2c3d4e5f6a7b".into()),
                Bind::Int(2)
            ]
        );
    }

    #[test]
    fn region_index_requires_region_id() {
        let err = parse_event_log_params("region_index=0").expect_err("invalid");
        assert_eq!(err.status(), 400);
        assert_eq!(
            err.body(),
            r#"{"detail":"region_index requires region_id"}"#
        );
    }

    #[test]
    fn before_and_after_bind_utc_timestamps() {
        let midnight = DateTime::parse_from_rfc3339("2026-05-01T00:00:00Z")
            .expect("date")
            .to_utc();
        assert_eq!(
            filters("before=2026-05-01T00:00:00Z&after=2026-05-01"),
            vec![LogFilter::Before(midnight), LogFilter::After(midnight)]
        );
        assert_eq!(
            filters("before=2026-05-01T03:00:00%2B03:00"),
            vec![LogFilter::Before(midnight)]
        );
    }

    #[test]
    fn pattern_filters_split_on_pipe_and_alias_tilde() {
        assert_eq!(
            filters("owner_pattern=a|b"),
            vec![LogFilter::Search("owner", vec!["a".into(), "b".into()])]
        );
        assert_eq!(
            filters("owner_pattern=~"),
            vec![LogFilter::Search("owner", vec!["%".into()])]
        );
        // An empty pattern still applies (`ILIKE '%%'` drops NULL owners); `|` alone is one term.
        assert_eq!(
            filters("owner_pattern="),
            vec![LogFilter::Search("owner", vec!["".into()])]
        );
        assert_eq!(
            filters("owner_pattern=%7C"),
            vec![LogFilter::Search("owner", vec!["|".into()])]
        );
        assert_eq!(
            filters("event_prefix_pattern=~"),
            vec![LogFilter::Prefix("event", vec!["".into()])]
        );
    }

    #[test]
    fn search_clauses_are_ilike_or_groups() {
        let (sql, binds) = event_log_where(&filters("owner_pattern=a|b"));
        assert_eq!(sql, " and (l.owner ilike $1 or l.owner ilike $2)");
        assert_eq!(
            binds,
            vec![Bind::Text("%a%".into()), Bind::Text("%b%".into())]
        );

        let (sql, binds) = event_log_where(&filters("dag_id_pattern="));
        assert_eq!(sql, " and l.dag_id ilike $1");
        assert_eq!(binds, vec![Bind::Text("%%".into())]);
    }

    #[test]
    fn prefix_clauses_follow_the_reference_bounds() {
        // `test_` strips to `test`; the last character bumps to `tesu`.
        let (sql, binds) = event_log_where(&filters("dag_id_prefix_pattern=test_"));
        assert_eq!(
            sql,
            " and l.dag_id >= $1 and l.dag_id < $2 and left(l.dag_id, 4) = $3"
        );
        assert_eq!(
            binds,
            vec![
                Bind::Text("test".into()),
                Bind::Text("tesu".into()),
                Bind::Text("test".into())
            ]
        );

        // `z` bumps out of the alphanumeric range, so the range has no upper bound.
        let (sql, _) = event_log_where(&[LogFilter::Prefix("dag_id", vec!["z".into()])]);
        assert_eq!(sql, " and l.dag_id >= $1 and left(l.dag_id, 1) = $2");

        // `~` is the match-all alias; an empty lower bound keeps only non-NULL values.
        let (sql, binds) = event_log_where(&filters("owner_prefix_pattern=~"));
        assert_eq!(sql, " and l.owner is not null");
        assert!(binds.is_empty());

        let (sql, _) = event_log_where(&[
            LogFilter::Prefix("dag_id", vec!["a".into()]),
            LogFilter::Prefix("dag_id", vec!["b".into()]),
        ]);
        assert_eq!(
            sql,
            " and l.dag_id >= $1 and l.dag_id < $2 and left(l.dag_id, 1) = $3 \
             and l.dag_id >= $4 and l.dag_id < $5 and left(l.dag_id, 1) = $6"
        );
    }

    #[test]
    fn where_clause_numbers_placeholders_and_joins_and() {
        let params = parse_event_log_params("dag_id=d&event=e&map_index=-1").expect("ok");
        let (sql, binds) = event_log_where(&params.filters);
        assert_eq!(
            sql,
            r#" and l.dag_id = $1 and l.event = $2 and l.map_index = $3"#
        );
        assert_eq!(
            binds,
            vec![
                Bind::Text("d".into()),
                Bind::Text("e".into()),
                Bind::Int(-1)
            ]
        );
    }

    #[test]
    fn no_filters_add_no_clause_and_the_rest_render_their_operator() {
        assert_eq!(event_log_where(&[]), (String::new(), Vec::new()));

        let params = parse_event_log_params(
            "task_instance_id=01890b7c1f5c7a0b8e5f2c3d4e5f6a7b&before=2026-05-01T00:00:00Z\
             &included_events=c&excluded_events=b",
        )
        .expect("ok");
        let (sql, binds) = event_log_where(&params.filters);
        assert_eq!(
            sql,
            " and l.task_instance_id = $1::uuid and l.dttm < $2 \
             and l.event <> all($3) and l.event = any($4)"
        );
        assert_eq!(
            binds,
            vec![
                Bind::Text("01890b7c-1f5c-7a0b-8e5f-2c3d4e5f6a7b".into()),
                Bind::Timestamp(
                    DateTime::parse_from_rfc3339("2026-05-01T00:00:00Z")
                        .expect("date")
                        .to_utc()
                ),
                Bind::Texts(vec!["b".into()]),
                Bind::Texts(vec!["c".into()]),
            ]
        );
    }

    #[test]
    fn order_by_is_repeatable_and_appends_the_primary_key() {
        let params = parse_event_log_params("order_by=-when&order_by=dag_id").expect("ok");
        assert_eq!(
            params.order,
            vec![
                (r#"l."dttm""#, true),
                (r#"l."dag_id""#, false),
                (EVENT_LOG_PK, true)
            ]
        );

        let params = parse_import_error_params("order_by=import_error_id").expect("ok");
        assert_eq!(params.order, vec![(IMPORT_ERROR_PK, false)]);
    }

    #[test]
    fn comma_separated_order_by_is_one_disallowed_attribute() {
        let err = parse_event_log_params("order_by=dag_id,-dag_id").expect_err("invalid");
        assert_eq!(err.status(), 400);
        assert_eq!(
            err.body(),
            r#"{"detail":"Ordering with 'dag_id,-dag_id' is disallowed or the attribute does not exist on the model"}"#
        );
    }

    #[test]
    fn unknown_order_field_is_a_400() {
        let err = parse_import_error_params("order_by=file_token").expect_err("invalid");
        assert_eq!(err.status(), 400);
        assert_eq!(
            err.body(),
            r#"{"detail":"Ordering with 'file_token' is disallowed or the attribute does not exist on the model"}"#
        );
    }

    #[test]
    fn more_than_ten_order_terms_is_a_400() {
        let query = (0..11)
            .map(|_| "order_by=dag_id")
            .collect::<Vec<_>>()
            .join("&");
        let err = parse_event_log_params(&query).expect_err("invalid");
        assert_eq!(err.status(), 400);
        assert_eq!(
            err.body(),
            r#"{"detail":"Ordering with more than 10 parameters is not allowed. Provided: ['dag_id', 'dag_id', 'dag_id', 'dag_id', 'dag_id', 'dag_id', 'dag_id', 'dag_id', 'dag_id', 'dag_id', 'dag_id']"}"#
        );
    }

    #[test]
    fn timestamps_match_pydantic() {
        assert_eq!(
            isoformat_z(
                DateTime::parse_from_rfc3339("2026-11-19T16:56:07.047160Z")
                    .expect("date")
                    .to_utc()
            ),
            "2026-11-19T16:56:07.047160Z"
        );
        assert_eq!(
            isoformat_z(
                DateTime::parse_from_rfc3339("2026-11-19T16:56:07Z")
                    .expect("date")
                    .to_utc()
            ),
            "2026-11-19T16:56:07Z"
        );
    }

    /// `[api] secret_key` defaults to the template's `{SECRET_KEY}` placeholder, which every
    /// reader of the template knows: it must never be used as the HMAC key (`get_mandatory_value`
    /// in the reference), or the file token's signature means nothing.
    #[test]
    fn a_placeholder_secret_key_cannot_sign() {
        assert_eq!(configured_secret(Some("{SECRET_KEY}".to_string())), None);
        assert_eq!(configured_secret(Some(String::new())), None);
        assert_eq!(configured_secret(None), None);
        assert_eq!(
            configured_secret(Some(" generated-secret ".to_string())),
            Some("generated-secret".to_string())
        );
    }

    #[test]
    fn file_token_is_ursafe_and_stable() {
        assert_eq!(
            file_token("secret", Some("example_dags"), "example_asset_partition.py"),
            ".eJyrVkoqzUvJSY3PS8xNVbJSSq1IzC0AclMS04uVdJSKUnMSSzLLUuPTMnNSc_KTkVQkFhenlsQXJBaVZJZk5ufpFVQq1QIAdKAdYQ.LZ3sozydvyWAvzezqdocIlssXqg"
        );
        assert_eq!(
            file_token("secret", Some("ui_parity"), "team_a/broken.py"),
            "eyJidW5kbGVfbmFtZSI6InVpX3Bhcml0eSIsInJlbGF0aXZlX2ZpbGVsb2MiOiJ0ZWFtX2EvYnJva2VuLnB5In0.R_PxR023bJoYgrDC0sAROYVCoHA"
        );
    }

    #[test]
    fn cursor_is_present_only_when_the_query_parameter_is() {
        let plain = parse_event_log_params("limit=2").expect("ok");
        assert_eq!(plain.cursor, None);
        assert_eq!(plain.offset, 0);

        let first = parse_event_log_params("limit=2&offset=5&cursor=").expect("ok");
        assert_eq!(
            first.cursor,
            Some(PreparedCursor {
                backward: false,
                raw_non_empty: false,
                values: Vec::new(),
            })
        );
        assert_eq!(first.offset, 5);

        let token = cursor::encode_cursor(&[CursorValue::Int(7)]);
        let forward = parse_event_log_params(&format!("order_by=id&cursor={token}")).expect("ok");
        assert_eq!(
            forward.cursor,
            Some(PreparedCursor {
                backward: false,
                raw_non_empty: true,
                values: vec![CursorValue::Int(7)],
            })
        );
        let backward =
            parse_event_log_params(&format!("order_by=id&cursor=~{token}")).expect("encoded tilde");
        assert!(backward.cursor.expect("cursor").backward);
        let encoded = parse_event_log_params(&format!("order_by=id&cursor=%7E{token}"))
            .expect("percent encoded tilde");
        assert!(encoded.cursor.expect("cursor").backward);
    }

    #[test]
    fn repeated_cursor_parameters_take_the_last_value() {
        let invalid_then_empty =
            parse_event_log_params("cursor=this-is-not-valid&cursor=").expect("last ok");
        assert!(!invalid_then_empty.cursor.expect("cursor").raw_non_empty);
        let err = parse_event_log_params("cursor=&cursor=this-is-not-valid").expect_err("last");
        assert_eq!(err.status(), 400);
        assert_eq!(err.body(), r#"{"detail":"Invalid cursor token"}"#);
    }

    #[test]
    fn cursor_rejects_sorting_by_extra_with_the_route_detail() {
        for query in [
            "order_by=extra&cursor=",
            "order_by=-extra&cursor=",
            "order_by=id&order_by=-extra&cursor=",
            "order_by=extra&cursor=this-is-not-valid",
        ] {
            let err = parse_event_log_params(query).expect_err("rejected");
            assert_eq!(err.status(), 400, "{query}");
            assert_eq!(
                err.body(),
                r#"{"detail":"Sorting by `extra` is not supported with cursor pagination"}"#,
                "{query}"
            );
        }
        let offset = parse_event_log_params("order_by=extra").expect("offset allows extra");
        assert_eq!(offset.cursor, None);
    }

    #[test]
    fn cursor_error_precedence_matches_the_route() {
        let region = parse_event_log_params("region_index=0&cursor=this-is-not-valid")
            .expect_err("region first");
        assert_eq!(
            region.body(),
            r#"{"detail":"region_index requires region_id"}"#
        );
        let disallowed =
            parse_event_log_params("order_by=nope&cursor=this-is-not-valid").expect_err("order");
        assert_eq!(disallowed.status(), 400);
        assert!(
            disallowed
                .body()
                .contains("Ordering with 'nope' is disallowed")
        );
        let bad_limit =
            parse_event_log_params("limit=-1&cursor=this-is-not-valid").expect_err("limit first");
        assert_eq!(bad_limit.status(), 422);
        let bad_offset = parse_event_log_params("offset=-1&cursor=").expect_err("offset first");
        assert_eq!(bad_offset.status(), 422);
    }

    #[test]
    fn cursor_token_errors_are_400_with_the_reference_details() {
        for (query, status, body) in [
            (
                "cursor=this-is-not-valid",
                400,
                r#"{"detail":"Invalid cursor token"}"#,
            ),
            ("cursor=~", 400, r#"{"detail":"Invalid cursor token"}"#),
            (
                "cursor=gaFhAQ",
                400,
                r#"{"detail":"Invalid cursor token structure"}"#,
            ),
            (
                "cursor=wA",
                400,
                r#"{"detail":"Invalid cursor token structure"}"#,
            ),
            (
                "cursor=kgAB",
                400,
                r#"{"detail":"Cursor token does not match current query shape"}"#,
            ),
            (
                "order_by=owner&order_by=id&cursor=kA",
                400,
                r#"{"detail":"Cursor token does not match current query shape"}"#,
            ),
        ] {
            let err = parse_event_log_params(query).expect_err(query);
            assert_eq!(err.status(), status, "{query}");
            assert_eq!(err.body(), body, "{query}");
        }
        let mismatch_type = cursor::encode_cursor(&[CursorValue::Str("x".into())]);
        let err = parse_event_log_params(&format!("cursor={mismatch_type}")).expect_err("type");
        assert_eq!(err.status(), 400);
        assert_eq!(err.body(), r#"{"detail":"Invalid cursor token"}"#);
    }

    #[test]
    fn cursor_clause_continues_placeholder_numbering_after_filters() {
        let mut out = Where::default();
        render_filter(&LogFilter::Equal("dag_id", "d".into()), &mut out);
        render_filter(&LogFilter::Equal("event", "e".into()), &mut out);
        let columns =
            event_log_sort_columns(&[(r#"l."owner_display_name""#, false), (r#"l."id""#, false)]);
        let prepared = PreparedCursor {
            backward: false,
            raw_non_empty: true,
            values: vec![CursorValue::Str("a".into()), CursorValue::Int(7)],
        };
        event_log_cursor_clause(&columns, &prepared, &mut out).expect("clause");
        let limit = out.bind(Bind::Int(3));
        let (sql, binds) = out.finish();
        assert_eq!(
            sql,
            r#" and l.dag_id = $1 and l.event = $2 and (((l."owner_display_name" >= $3 OR l."owner_display_name" IS NULL) AND ((l."owner_display_name" > $4 OR l."owner_display_name" IS NULL) OR (l."id" > $5 OR l."id" IS NULL))))"#
        );
        assert_eq!(limit, "$6");
        assert_eq!(
            binds,
            vec![
                Bind::Text("d".into()),
                Bind::Text("e".into()),
                Bind::Text("a".into()),
                Bind::Text("a".into()),
                Bind::Int(7),
                Bind::Int(3),
            ]
        );

        let mut out = Where::default();
        render_filter(&LogFilter::Equal("dag_id", "d".into()), &mut out);
        let backward = PreparedCursor {
            backward: true,
            raw_non_empty: true,
            values: vec![CursorValue::Null, CursorValue::Int(7)],
        };
        event_log_cursor_clause(&columns, &backward, &mut out).expect("clause");
        let (sql, binds) = out.finish();
        assert_eq!(
            sql,
            r#" and l.dag_id = $1 and ((TRUE AND (l."owner_display_name" IS NOT NULL OR l."id" < $2)))"#
        );
        assert_eq!(binds, vec![Bind::Text("d".into()), Bind::Int(7)]);
    }

    #[test]
    fn the_event_log_select_keeps_the_raw_owner_display_name_for_cursors() {
        assert!(EVENT_LOG_SELECT.contains("l.owner_display_name as raw_owner_display_name"));
        assert!(
            EVENT_LOG_SELECT.contains(
                "coalesce(nullif(l.owner_display_name, ''), l.owner) as owner_display_name"
            )
        );
        assert_eq!(EXACT_COUNT_LIMIT, 50_000);
    }

    #[test]
    fn import_error_filters_parse_aliases_and_empty_values() {
        let params = parse_import_error_params(
            "filename_pattern=foo|bar&filename_prefix_pattern=~&filename=&bundle_name=ui_parity&other=x",
        )
        .expect("ok");
        assert_eq!(params.filename_pattern.as_deref(), Some("foo|bar"));
        assert_eq!(params.filename_prefix_pattern.as_deref(), Some(""));
        assert_eq!(params.filename, None);
        assert_eq!(params.bundle_name.as_deref(), Some("ui_parity"));

        let params = parse_import_error_params("filename_pattern=~").expect("ok");
        assert_eq!(params.filename_pattern.as_deref(), Some("%"));
    }

    #[test]
    fn import_error_filters_build_scoped_parameterized_where_clauses() {
        let params = parse_import_error_params(
            "filename_pattern=foo|bar&filename=a.py&bundle_name=ui_parity",
        )
        .expect("ok");
        let (sql, binds) = import_error_filters(&params);
        assert_eq!(
            sql,
            " and (e.filename ilike $3 or e.filename ilike $4) and e.filename = $5 and e.bundle_name = $6"
        );
        assert_eq!(
            binds,
            vec![
                Bind::Text("%foo%".into()),
                Bind::Text("%bar%".into()),
                Bind::Text("a.py".into()),
                Bind::Text("ui_parity".into()),
            ]
        );

        let params = parse_import_error_params("filename_prefix_pattern=dir/|other").expect("ok");
        let (sql, binds) = import_error_filters(&params);
        assert!(
            sql.starts_with(
                " and (e.filename >= $3 and e.filename < $4 and left(e.filename, 3) = $5 or "
            ),
            "{sql}"
        );
        assert_eq!(binds[0], Bind::Text("dir".into()));
        assert_eq!(binds[1], Bind::Text("dis".into()));
        assert!(import_error_where().starts_with("where (exists "));
    }
}
