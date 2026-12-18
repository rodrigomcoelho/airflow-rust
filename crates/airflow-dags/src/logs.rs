//! `GET …/taskInstances/{task_id}/logs/{try_number}` and `…/externalLogUrl/{try_number}`.
//!
//! Sources: `core_api/routes/public/log.py:60-200` (accept header, token, the 404, the NDJSON and
//! JSON bodies), `utils/log/log_reader.py:65-180` (the no-log messages and stream loop) and
//! `utils/log/file_task_handler.py:180-940` (filename templates, local read, structured-line
//! parsing, sort key, dedupe and the source group).
//!
//! Only the shapes this hybrid can serve identically are native, and the route glue asks
//! [`supported`] first: the task must have a local log file (rotated or split files are
//! interleaved), be finished (a running or deferred task reads the worker's log server), use one
//! of the two built-in filename templates, not carry a continuation token and not depend on remote
//! logging or a custom logging config. A dynamic region adds its loop position to the path.
//! Everything else proxies (ADR-073). The native UI calls [`read`] without that check, so `read` also answers for
//! a missing or split log; only the worker's log server stays out of reach.

use std::path::{Path, PathBuf};

use chrono::{DateTime, Utc};
use serde_json::{Map, Value, json};
use sqlx::{PgPool, Row};
use uuid::Uuid;

use crate::dag_list::parse_datetime;
use crate::query::QueryParamError;
use crate::task_coordinates::ResolvedScope;
use crate::task_scope::MapIndex;

const DEFAULT_SORT_MILLIS: i128 = 946_684_800_000;
const SORT_KEY_OFFSET: i128 = 10_000_000;
const TEMPLATE_2: &str = "dag_id={{ ti.dag_id }}/run_id={{ ti.run_id }}/task_id={{ ti.task_id }}/\
{% if ti.map_index >= 0 %}map_index={{ ti.map_index }}/{% endif %}\
attempt={{ try_number|default(ti.try_number) }}.log";
const TEMPLATE_1: &str = "{{ ti.dag_id }}/{{ ti.task_id }}/{{ ts }}/{{ try_number }}.log";

/// `log_template.filename` rows shipped by Airflow; any other template is declined.
fn builtin_template(filename: &str) -> bool {
    filename == TEMPLATE_1 || filename == TEMPLATE_2
}

#[derive(Debug)]
struct RunInfo {
    log_template_id: Option<i32>,
    logical_date: Option<DateTime<Utc>>,
    run_after: Option<DateTime<Utc>>,
    state: Option<String>,
    hostname: Option<String>,
    region_id: Uuid,
    region_index: i32,
    updated_at: Option<DateTime<Utc>>,
    /// `ti.dag_version_id or run.created_dag_version_id`, the Dag that classifies regions.
    version: Option<Uuid>,
}

async fn load(
    pool: &PgPool,
    dag_id: &str,
    run_id: &str,
    task_id: &str,
    try_number: i32,
    map_index: i32,
    region_id: Option<Uuid>,
) -> Result<Option<RunInfo>, sqlx::Error> {
    let row = sqlx::query(
        r#"
        select dr.log_template_id, dr.logical_date, dr.run_after,
               ti.state, ti.hostname, ti.region_id::text as region_id, ti.region_index, ti.try_number,
               ti.updated_at,
               coalesce(ti.dag_version_id, dr.created_dag_version_id)::text as version
          from task_instance ti
          join dag_run dr on dr.dag_id = ti.dag_id and dr.run_id = ti.run_id
         where ti.dag_id = $1 and ti.run_id = $2 and ti.task_id = $3
           and ti.try_number = $4 and ti.region_index = $5
           and ($6::uuid is null or ti.region_id = $6::uuid)
         order by ti.id limit 1
        "#,
    )
    .bind(dag_id)
    .bind(run_id)
    .bind(task_id)
    .bind(try_number)
    .bind(map_index)
    .bind(region_id.map(|id| id.to_string()))
    .fetch_optional(pool)
    .await?;
    let Some(row) = row else { return Ok(None) };
    Ok(Some(RunInfo {
        log_template_id: row.try_get("log_template_id")?,
        logical_date: row.try_get("logical_date")?,
        run_after: row.try_get("run_after")?,
        state: row.try_get("state")?,
        hostname: row.try_get("hostname")?,
        region_id: Uuid::parse_str(&row.try_get::<String, _>("region_id")?)
            .map_err(|err| sqlx::Error::Decode(Box::new(err)))?,
        region_index: row.try_get("region_index")?,
        updated_at: row.try_get("updated_at")?,
        version: row
            .try_get::<Option<String>, _>("version")?
            .and_then(|id| Uuid::parse_str(&id).ok()),
    }))
}

async fn template(pool: &PgPool, id: Option<i32>) -> Result<Option<String>, sqlx::Error> {
    let sql = match id {
        Some(_) => "select filename from log_template where id = $1",
        None => "select filename from log_template order by id limit 1",
    };
    let mut query = sqlx::query_scalar::<_, String>(sql);
    if let Some(id) = id {
        query = query.bind(id);
    }
    query.fetch_optional(pool).await
}

fn logs_folder() -> String {
    airflow_config::get("logging", "base_log_folder").unwrap_or_else(|| "/opt/airflow/logs".into())
}

/// The folder shown in the source group; the hybrid reads a host folder but answers the
/// container's path so the body matches the reference (ADR-073).
fn display_folder() -> String {
    std::env::var("RUST_LOG_DISPLAY_FOLDER").unwrap_or_else(|_| logs_folder())
}

fn render(
    template: &str,
    info: &RunInfo,
    dag_id: &str,
    run_id: &str,
    task_id: &str,
    try_number: i32,
    map_index: i32,
) -> String {
    if template == TEMPLATE_1 {
        let ts = info
            .logical_date
            .or(info.run_after)
            .map(crate::dags_write::python_isoformat)
            .unwrap_or_default();
        return format!("{dag_id}/{task_id}/{ts}/{try_number}.log");
    }
    let map_index = if map_index >= 0 {
        format!("map_index={map_index}/")
    } else {
        String::new()
    };
    format!("dag_id={dag_id}/run_id={run_id}/task_id={task_id}/{map_index}attempt={try_number}.log")
}

/// `render_task_log_filename` (`utils/log/task_log_address.py`): the pinned template, with the
/// regional `log_position` inserted as the parent folder (no built-in template consumes it).
async fn relative_path(
    pool: &PgPool,
    template: &str,
    info: &RunInfo,
    dag_id: &str,
    run_id: &str,
    task_id: &str,
    try_number: i32,
) -> Result<String, String> {
    let (position, map_index) = crate::task_coordinates::log_address(
        pool,
        dag_id,
        run_id,
        task_id,
        info.version,
        info.region_id,
        info.region_index,
    )
    .await?;
    let filename = render(
        template, info, dag_id, run_id, task_id, try_number, map_index,
    );
    Ok(with_position(&filename, &position))
}

/// `PurePosixPath(filename).parent / position / name`.
fn with_position(filename: &str, position: &str) -> String {
    if position.is_empty() {
        return filename.to_string();
    }
    match filename.rsplit_once('/') {
        Some((parent, name)) if !parent.is_empty() => format!("{parent}/{position}/{name}"),
        Some((_, name)) => format!("/{position}/{name}"),
        None => format!("{position}/{filename}"),
    }
}

/// `_read_from_local` (`file_task_handler.py:852-889`), the matches by name, each with its resolved
/// path: a rotated log is read only when its
/// resolved path stays inside the base log folder, so a symlink planted in the folder cannot make
/// the API disclose a file elsewhere on the host.
fn matching_files(path: &Path) -> Vec<(PathBuf, PathBuf)> {
    matching_files_in(Path::new(&logs_folder()), path)
}

fn matching_files_in(base: &Path, path: &Path) -> Vec<(PathBuf, PathBuf)> {
    let (Some(parent), Some(name)) = (
        path.parent(),
        path.file_name().and_then(|name| name.to_str()),
    ) else {
        return Vec::new();
    };
    let Ok(entries) = std::fs::read_dir(parent) else {
        return Vec::new();
    };
    let Ok(base) = std::fs::canonicalize(base) else {
        return Vec::new();
    };
    let mut files: Vec<(PathBuf, PathBuf)> = entries
        .flatten()
        .map(|entry| entry.path())
        .filter(|candidate| {
            candidate
                .file_name()
                .and_then(|file| file.to_str())
                .is_some_and(|file| file.starts_with(name))
        })
        .filter_map(|candidate| {
            let resolved = std::fs::canonicalize(&candidate).ok()?;
            resolved.starts_with(&base).then_some((candidate, resolved))
        })
        .collect();
    files.sort();
    files
}

/// A query boolean: `Ok(None)` when absent, `Err(())` when invalid.
fn query_bool(query: &str, name: &str) -> Result<Option<bool>, ()> {
    let Some(value) = query_value(query, name) else {
        return Ok(None);
    };
    match value.to_ascii_lowercase().as_str() {
        "true" | "1" | "on" | "yes" | "y" | "t" => Ok(Some(true)),
        "false" | "0" | "off" | "no" | "n" | "f" => Ok(Some(false)),
        _ => Err(()),
    }
}

fn query_value(query: &str, name: &str) -> Option<String> {
    query
        .split('&')
        .filter(|pair| !pair.is_empty())
        .filter_map(|pair| {
            let (key, value) = pair.split_once('=').unwrap_or((pair, ""));
            (crate::dag_list::percent_decode(key) == name)
                .then(|| crate::dag_list::percent_decode(value))
        })
        .next_back()
}

/// The route's own pydantic errors, after the `TaskScopeDep` parameters: `try_number` (path) and
/// `full_content` (query).
pub fn route_errors(raw_try_number: &str, query: &str) -> Vec<QueryParamError> {
    let mut errors = Vec::new();
    match raw_try_number.parse::<i32>() {
        Err(_) => errors.push(crate::query::path_int_parsing("try_number", raw_try_number)),
        Ok(value) if value < 0 => {
            let mut error = crate::query::greater_than_equal("try_number", raw_try_number, 0);
            error.loc = Box::new(vec![json!("path"), json!("try_number")]);
            errors.push(error);
        }
        Ok(_) => {}
    }
    if query_bool(query, "full_content").is_err() {
        let raw = query_value(query, "full_content").unwrap_or_default();
        errors.push(crate::query::bool_parsing("full_content", &raw));
    }
    errors
}

/// `conf.getboolean`; a value the reference rejects counts as on, so it proxies.
fn config_true(section: &str, key: &str) -> bool {
    airflow_config::get(section, key)
        .is_some_and(|value| airflow_config::parse_bool(&value).unwrap_or(true))
}

fn config_set(section: &str, key: &str) -> bool {
    airflow_config::get(section, key).is_some_and(|value| !value.trim().is_empty())
}

/// Remote reads, a custom logging config or read handler and a custom timestamp parser run
/// provider or user Python code, so those deployments keep the reference (ADR-073 follow-ups).
fn config_supported() -> bool {
    !config_true("logging", "remote_logging")
        && !config_set("logging", "logging_config_class")
        && !config_set("logging", "interleave_timestamp_parser")
        && airflow_config::get("logging", "task_log_reader")
            .is_none_or(|value| value.trim() == "task")
}

/// The route's `TaskScopeDep`, in FastAPI's order: the dependency's own pydantic errors join the
/// route's; once its parameters parse, its checks and the resolver answer first, then the route's
/// errors (`try_number`, `full_content`).
pub async fn scope(
    dag_id: &str,
    run_id: &str,
    task_id: &str,
    raw_try_number: &str,
    query: &str,
) -> Result<ResolvedScope, crate::task_scope::Error> {
    let route = route_errors(raw_try_number, query);
    let parsed = match crate::task_scope::parse(query, MapIndex::Query, &[]) {
        Ok(parsed) => parsed,
        Err(err) if err.body().starts_with(r#"{"detail":["#) => {
            return Err(crate::task_scope::parse(query, MapIndex::Query, &route)
                .err()
                .unwrap_or(err));
        }
        Err(err) => return Err(err),
    };
    let resolved = crate::resolve_scope(dag_id, run_id, task_id, parsed).await?;
    if !route.is_empty() {
        return Err(crate::task_scope::Error::invalid(&route));
    }
    Ok(resolved)
}

/// Any `TaskScopeDep` parameter that needs the coordinate resolver.
pub fn has_scope_param(query: &str) -> bool {
    ["region_id", "region_index", "map_index"]
        .iter()
        .any(|name| query_value(query, name).is_some())
}

/// Whether the route glue may answer this request natively instead of proxying it.
pub async fn supported(
    dag_id: &str,
    run_id: &str,
    task_id: &str,
    raw_try_number: &str,
    query: &str,
) -> bool {
    if query_value(query, "token").is_some() || !config_supported() {
        return false;
    }
    let Ok(try_number) = raw_try_number.parse::<i32>() else {
        return true;
    };
    if try_number < 0 {
        return true;
    }
    // A scope or parameter error is the route's own answer.
    let Ok(scope) = self::scope(dag_id, run_id, task_id, raw_try_number, query).await else {
        return true;
    };
    let Ok(pool) = crate::task_state_store::db().await else {
        return false;
    };
    let info = match load(
        pool,
        dag_id,
        run_id,
        task_id,
        try_number,
        scope.region_index,
        Some(scope.region_id),
    )
    .await
    {
        Ok(Some(info)) => info,
        Ok(None) => return true,
        Err(_) => return false,
    };
    if matches!(info.state.as_deref(), Some("running" | "deferred")) {
        return false;
    }
    if try_number == 0 {
        return true;
    }
    let Ok(Some(filename)) = template(pool, info.log_template_id).await else {
        return false;
    };
    if !builtin_template(&filename) {
        return false;
    }
    let Ok(relative) =
        relative_path(pool, &filename, &info, dag_id, run_id, task_id, try_number).await
    else {
        return false;
    };
    // No local file means the worker's log server, which is not native yet.
    !matching_files(&PathBuf::from(logs_folder()).join(relative)).is_empty()
}

/// `remote_logging` decides whether `externalLogUrl` has a handler that can answer.
pub fn external_supported() -> bool {
    airflow_config::get("logging", "remote_logging")
        .is_none_or(|value| !value.trim().eq_ignore_ascii_case("true"))
}

/// The source line of a try without a local log (`file_task_handler.py:630-640, 890-907`). The
/// reference asks the worker's log server once the try has run; the native reader does not
/// (ADR-073), so it says that instead of reporting an empty log.
fn served_logs_source(info: &RunInfo) -> Option<&'static str> {
    match info.state.as_deref() {
        None | Some("scheduled" | "queued" | "restarting" | "awaiting_input") => None,
        _ if info.hostname.as_deref().unwrap_or_default().is_empty() => Some(
            "Could not read served logs: Hostname not available for worker. \
             Please check your `hostname_callable` configuration.",
        ),
        _ => Some(
            "Could not read served logs: there is no log file in the local log folder, and this \
             page does not read logs from the worker.",
        ),
    }
}

/// `get_no_log_state_message` (`log_reader.py:65-95`).
fn no_log_messages(info: &RunInfo) -> Vec<Message> {
    let event = match info.state.as_deref() {
        Some("skipped") => "Task was skipped — no logs available.",
        Some("upstream_failed") => "Task did not run because upstream task(s) failed.",
        _ => "No logs available for this task.",
    };
    let header = |event: &str| Message {
        timestamp: None,
        timestamp_set: true,
        event: event.to_string(),
        extras: Vec::new(),
    };
    vec![
        header("::group::Log message source details"),
        header("::endgroup::"),
        Message {
            timestamp: Some(info.updated_at.unwrap_or_else(Utc::now)),
            timestamp_set: true,
            event: event.to_string(),
            extras: Vec::new(),
        },
    ]
}

#[derive(Debug, Clone)]
struct Message {
    timestamp: Option<DateTime<Utc>>,
    timestamp_set: bool,
    event: String,
    extras: Vec<(String, Value)>,
}

impl Message {
    fn header(event: &str) -> Self {
        Message {
            timestamp: None,
            timestamp_set: false,
            event: event.to_string(),
            extras: Vec::new(),
        }
    }

    fn equals(&self, other: &Self) -> bool {
        self.timestamp == other.timestamp
            && self.event == other.event
            && self.extras.len() == other.extras.len()
            && self.extras.iter().all(|(key, value)| {
                other
                    .extras
                    .iter()
                    .any(|(other_key, other_value)| other_key == key && other_value == value)
            })
    }

    fn to_value(&self, include_unset: bool) -> Value {
        let mut map = Map::new();
        if self.timestamp_set || include_unset {
            map.insert(
                "timestamp".to_string(),
                self.timestamp
                    .map(|when| json!(crate::dag_list::isoformat_z(Some(when)).unwrap_or_default()))
                    .unwrap_or(Value::Null),
            );
        }
        map.insert("event".to_string(), json!(self.event));
        for (key, value) in &self.extras {
            map.insert(key.clone(), value.clone());
        }
        Value::Object(map)
    }

    fn ndjson(&self) -> String {
        serde_json::to_string(&self.to_value(true)).expect("log message always serialises")
    }
}

fn structured(line: &str) -> Option<Message> {
    let Value::Object(map) = serde_json::from_str::<Value>(line).ok()? else {
        return None;
    };
    let event = map.get("event")?.as_str()?.to_string();
    let timestamp_set = map.contains_key("timestamp");
    let timestamp = match map.get("timestamp") {
        None | Some(Value::Null) => None,
        Some(Value::String(text)) => Some(parse_datetime(text)?),
        Some(Value::Number(number)) => {
            let seconds = number.as_f64()?;
            Some(DateTime::from_timestamp(
                seconds.trunc() as i64,
                (seconds.fract().abs() * 1e9) as u32,
            )?)
        }
        Some(_) => return None,
    };
    let extras = map
        .into_iter()
        .filter(|(key, _)| key != "event" && key != "timestamp")
        .collect();
    Some(Message {
        timestamp,
        timestamp_set,
        event,
        extras,
    })
}

/// `_parse_timestamp` (`file_task_handler.py:196-201`): the leading `[…]` token.
fn line_timestamp(line: &str) -> Option<DateTime<Utc>> {
    let (token, _) = line.split_once(' ')?;
    let token = token.strip_prefix('[')?.strip_suffix(']')?;
    parse_datetime(token)
}

/// Parse, sort by `_create_sort_key` and dedupe (`file_task_handler.py:180-390`). The line
/// index and the sticky timestamp start over in each file.
fn messages<T: AsRef<str>>(contents: &[T]) -> Vec<Message> {
    let mut parsed: Vec<(i128, Message)> = Vec::new();
    for content in contents {
        let mut running: Option<DateTime<Utc>> = None;
        let mut next: Option<DateTime<Utc>> = None;
        for (index, line) in content.as_ref().split('\n').enumerate() {
            if line.is_empty() {
                continue;
            }
            let message = match structured(line) {
                Some(message) => {
                    if let Some(timestamp) = message.timestamp {
                        running = Some(timestamp);
                    }
                    message
                }
                None => {
                    if let Some(timestamp) = line_timestamp(line) {
                        next = Some(timestamp);
                    }
                    if next.is_some() {
                        running = next;
                    }
                    Message {
                        timestamp: next,
                        timestamp_set: true,
                        event: line.to_string(),
                        extras: Vec::new(),
                    }
                }
            };
            let millis =
                running.map_or(DEFAULT_SORT_MILLIS, |when| when.timestamp_millis() as i128);
            parsed.push((millis * SORT_KEY_OFFSET + index as i128, message));
        }
    }
    parsed.sort_by_key(|(key, _)| *key);
    let mut out: Vec<Message> = Vec::with_capacity(parsed.len());
    for (key, message) in parsed {
        let default_timestamp = key.div_euclid(SORT_KEY_OFFSET) == DEFAULT_SORT_MILLIS;
        let duplicate = out.last().is_some_and(|last| last.equals(&message)) && !default_timestamp;
        if !duplicate {
            out.push(message);
        }
    }
    out
}

pub struct Answer {
    pub content_type: &'static str,
    pub body: String,
}

impl Answer {
    fn ndjson(messages: &[Message]) -> Self {
        let mut body = String::new();
        for message in messages {
            body.push_str(&message.ndjson());
            body.push('\n');
        }
        Answer {
            content_type: "application/x-ndjson",
            body,
        }
    }

    fn json(messages: &[Message]) -> Self {
        let content: Vec<Value> = messages
            .iter()
            .map(|message| message.to_value(false))
            .collect();
        Answer {
            content_type: "application/json",
            body: json!({ "content": content, "continuation_token": null }).to_string(),
        }
    }
}

pub struct Errors;

impl Errors {
    pub fn path_int(field: &str, raw: &str) -> String {
        json!({
            "detail": [{
                "type": "int_parsing",
                "loc": ["path", field],
                "msg": "Input should be a valid integer, unable to parse string as an integer",
                "input": raw,
            }]
        })
        .to_string()
    }

    pub fn non_negative(field: &str, raw: &str) -> String {
        json!({
            "detail": [{
                "type": "greater_than_equal",
                "loc": ["path", field],
                "msg": "Input should be greater than or equal to 0",
                "input": raw,
                "ctx": {"ge": 0},
            }]
        })
        .to_string()
    }

    pub fn positive(field: &str, raw: &str) -> String {
        json!({
            "detail": [{
                "type": "greater_than",
                "loc": ["path", field],
                "msg": "Input should be greater than 0",
                "input": raw,
                "ctx": {"gt": 0},
            }]
        })
        .to_string()
    }

    pub const NOT_FOUND: &'static str = r#"{"detail":"TaskInstance not found"}"#;
    pub const NO_EXTERNAL: &'static str =
        r#"{"detail":"Task log handler does not support external logs."}"#;
    pub const ACCEPT: &'static str =
        r#"{"detail":"Only application/json or application/x-ndjson is supported"}"#;
}

/// Resolve the accept header the way `header_accept_json_or_ndjson_depends` does.
pub fn wants_ndjson(accept: Option<&str>) -> Option<bool> {
    let accept = accept.unwrap_or("*/*");
    if accept.starts_with("*/*") || accept.starts_with("application/json") {
        return Some(false);
    }
    if accept.starts_with("application/x-ndjson") {
        return Some(true);
    }
    None
}

/// The `logs/{try_number}` body; `Err(status, body)` on the route's own errors.
pub async fn read(
    dag_id: &str,
    run_id: &str,
    task_id: &str,
    raw_try_number: &str,
    map_index: i32,
    region_id: Option<Uuid>,
    ndjson: bool,
) -> Result<Answer, (u16, String)> {
    let Ok(try_number) = raw_try_number.parse::<i32>() else {
        return Err((422, Errors::path_int("try_number", raw_try_number)));
    };
    if try_number < 0 {
        return Err((422, Errors::non_negative("try_number", raw_try_number)));
    }
    let pool = crate::task_state_store::db()
        .await
        .map_err(|err| (500, json!({ "detail": err }).to_string()))?;
    let info = load(
        pool, dag_id, run_id, task_id, try_number, map_index, region_id,
    )
    .await
    .map_err(|err| (500, json!({ "detail": err.to_string() }).to_string()))?
    .ok_or((404, Errors::NOT_FOUND.to_string()))?;
    if try_number == 0 {
        let messages = no_log_messages(&info);
        return Ok(if ndjson {
            Answer::ndjson(&messages)
        } else {
            Answer::json(&messages)
        });
    }
    let filename = template(pool, info.log_template_id)
        .await
        .map_err(|err| (500, json!({ "detail": err.to_string() }).to_string()))?
        .ok_or((
            500,
            json!({ "detail": "No log_template entry found" }).to_string(),
        ))?;
    if !builtin_template(&filename) {
        return Err((
            500,
            json!({ "detail": "unsupported log template" }).to_string(),
        ));
    }
    let relative = relative_path(pool, &filename, &info, dag_id, run_id, task_id, try_number)
        .await
        .map_err(|err| (500, json!({ "detail": err }).to_string()))?;
    let path = PathBuf::from(logs_folder()).join(&relative);
    let (files, contents): (Vec<PathBuf>, Vec<String>) = matching_files(&path)
        .into_iter()
        .filter_map(|(file, resolved)| {
            let content = std::fs::read(resolved).ok()?;
            Some((file, String::from_utf8_lossy(&content).into_owned()))
        })
        .unzip();
    let shown = PathBuf::from(display_folder()).join(&relative);
    let mut messages = vec![Message::header("::group::Log message source details")];
    messages.extend(files.iter().filter_map(|file| {
        Some(Message::header(
            &shown.with_file_name(file.file_name()?).to_string_lossy(),
        ))
    }));
    if files.is_empty() {
        messages.extend(served_logs_source(&info).map(Message::header));
    }
    messages.push(Message::header("::endgroup::"));
    messages.extend(self::messages(&contents));
    Ok(if ndjson {
        Answer::ndjson(&messages)
    } else {
        Answer::json(&messages)
    })
}

/// `externalLogUrl/{try_number}` when the configured handler has no external link.
pub fn external(raw_try_number: &str) -> Result<(), (u16, String)> {
    let Ok(try_number) = raw_try_number.parse::<i32>() else {
        return Err((422, Errors::path_int("try_number", raw_try_number)));
    };
    if try_number <= 0 {
        return Err((422, Errors::positive("try_number", raw_try_number)));
    }
    Err((400, Errors::NO_EXTERNAL.to_string()))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_structured_line_reorders_timestamp_event_then_extras() {
        let message = structured(
            r#"{"level":"info","timestamp":"2026-11-19T18:54:46.636439Z","event":"hi","n":1}"#,
        )
        .expect("valid");
        assert_eq!(
            message.ndjson(),
            r#"{"timestamp":"2026-11-19T18:54:46.636439Z","event":"hi","level":"info","n":1}"#
        );
        assert_eq!(
            message.to_value(false).to_string(),
            r#"{"timestamp":"2026-11-19T18:54:46.636439Z","event":"hi","level":"info","n":1}"#
        );
    }

    #[test]
    fn extras_keep_the_file_order() {
        let direct: serde_json::Value = serde_json::from_str(r#"{"z":1,"a":2}"#).expect("json");
        assert_eq!(direct.to_string(), r#"{"z":1,"a":2}"#);
        let message = structured(r#"{"event":"e","z":1,"a":2}"#).expect("valid");
        assert_eq!(
            message.ndjson(),
            r#"{"timestamp":null,"event":"e","z":1,"a":2}"#
        );
    }

    #[test]
    fn a_plain_line_takes_the_sticky_timestamp() {
        let parsed = messages(&["[2026-11-19T00:00:01Z] first\nplain second\n"]);
        assert_eq!(parsed.len(), 2);
        assert_eq!(parsed[0].event, "[2026-11-19T00:00:01Z] first");
        assert_eq!(parsed[1].timestamp, parsed[0].timestamp);
        assert!(parsed[1].timestamp_set);
    }

    #[test]
    fn the_sort_key_reorders_out_of_order_timestamps() {
        let parsed = messages(&[
            "{\"timestamp\":\"2026-11-19T00:00:02Z\",\"event\":\"late\"}\n\
             {\"timestamp\":\"2026-11-19T00:00:01Z\",\"event\":\"early\"}\n",
        ]);
        assert_eq!(parsed[0].event, "early");
        assert_eq!(parsed[1].event, "late");
    }

    #[test]
    fn identical_timestamped_neighbours_are_deduped_but_null_ones_are_not() {
        let parsed = messages(&["{}\n{}\n"]);
        assert_eq!(parsed.len(), 2);
        let parsed = messages(
            &["{\"timestamp\":\"2026-11-19T00:00:01Z\",\"event\":\"x\"}\n\
             {\"timestamp\":\"2026-11-19T00:00:01Z\",\"event\":\"x\"}\n"],
        );
        assert_eq!(parsed.len(), 1);
    }

    #[test]
    fn split_logs_interleave_and_restart_the_sticky_timestamp() {
        let parsed = messages(&[
            "{\"timestamp\":\"2026-11-19T00:00:01Z\",\"event\":\"a\"}\n\
             {\"timestamp\":\"2026-11-19T00:00:03Z\",\"event\":\"c\"}\n",
            "plain\n{\"timestamp\":\"2026-11-19T00:00:02Z\",\"event\":\"b\"}\n\
             {\"timestamp\":\"2026-11-19T00:00:03Z\",\"event\":\"c\"}\n",
        ]);
        let events: Vec<&str> = parsed
            .iter()
            .map(|message| message.event.as_str())
            .collect();
        assert_eq!(events, ["plain", "a", "b", "c"]);
        assert_eq!(parsed[0].timestamp, None);
    }

    #[test]
    fn the_log_position_becomes_the_parent_folder() {
        assert_eq!(with_position("a/b/attempt=1.log", ""), "a/b/attempt=1.log");
        assert_eq!(
            with_position("a/b/attempt=1.log", "pass=1/map=2"),
            "a/b/pass=1/map=2/attempt=1.log"
        );
        assert_eq!(
            with_position("attempt=1.log", "pass=0"),
            "pass=0/attempt=1.log"
        );
    }

    #[test]
    fn route_errors_follow_the_path_then_the_query() {
        assert!(route_errors("1", "full_content=true").is_empty());
        let errors: Vec<Value> = route_errors("-1", "full_content=maybe")
            .iter()
            .map(QueryParamError::to_json)
            .collect();
        assert_eq!(errors[0]["loc"], json!(["path", "try_number"]));
        assert_eq!(errors[0]["type"], "greater_than_equal");
        assert_eq!(errors[1]["loc"], json!(["query", "full_content"]));
        assert_eq!(route_errors("x", "")[0].kind, "int_parsing");
    }

    #[test]
    fn the_accept_header_follows_the_reference() {
        assert_eq!(wants_ndjson(None), Some(false));
        assert_eq!(wants_ndjson(Some("*/*")), Some(false));
        assert_eq!(wants_ndjson(Some("application/x-ndjson")), Some(true));
        assert_eq!(wants_ndjson(Some("text/html")), None);
    }

    #[cfg(unix)]
    #[test]
    fn a_symlink_out_of_the_log_folder_is_not_a_match() {
        let root = std::env::temp_dir().join(format!("airflow-logs-{}", Uuid::new_v4()));
        let base = root.join("logs");
        let outside = root.join("outside");
        let dir = base.join("run");
        std::fs::create_dir_all(&dir).expect("base dir");
        std::fs::create_dir_all(&outside).expect("outside dir");
        std::fs::write(outside.join("attempt=1.log"), "secret\n").expect("secret file");
        std::fs::write(dir.join("attempt=2.log"), "ok\n").expect("log file");
        std::os::unix::fs::symlink(outside.join("attempt=1.log"), dir.join("attempt=1.log"))
            .expect("outside symlink");
        std::os::unix::fs::symlink(dir.join("attempt=2.log"), dir.join("attempt=3.log"))
            .expect("inside symlink");

        assert!(matching_files_in(&base, &dir.join("attempt=1.log")).is_empty());
        assert_eq!(
            matching_files_in(&base, &dir.join("attempt=2.log")).len(),
            1
        );
        assert_eq!(
            matching_files_in(&base, &dir.join("attempt=3.log")).len(),
            1
        );
        std::fs::remove_dir_all(&root).ok();
    }
}
