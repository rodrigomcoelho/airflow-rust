//! `GET …/taskInstances/{task_id}/logs/{try_number}` and `…/externalLogUrl/{try_number}`.
//!
//! Sources: `core_api/routes/public/log.py:60-200` (accept header, token, the 404, the NDJSON and
//! JSON bodies), `utils/log/log_reader.py:65-180` (the no-log messages and stream loop) and
//! `utils/log/file_task_handler.py:180-940` (filename templates, local read, structured-line
//! parsing, sort key, dedupe and the source group).
//!
//! Only the shapes this hybrid can serve identically are native, and the route glue asks
//! [`supported`] first. The local files (rotated or split ones interleaved) and the worker's or
//! triggerer's log server ([`crate::served_logs`]) are read like `FileTaskHandler._read`; the
//! filename comes from any template [`crate::log_template`] renders, with a dynamic region's loop
//! position. Proxied (ADR-073): remote logging or a custom logging config, a running try whose
//! executor serves its own logs, and `externalLogUrl` when `remote_logging` is on. The native UI
//! calls [`read`] without that check.

use std::cmp::Reverse;
use std::collections::BinaryHeap;
use std::fs::File;
use std::io::{BufRead, BufReader};
use std::path::{Path, PathBuf};
use std::sync::OnceLock;

use chrono::{DateTime, Utc};
use serde_json::{Map, Value, json};
use sqlx::{PgPool, Row};
use tokio::sync::mpsc;
use uuid::Uuid;

use crate::dag_list::parse_datetime;
use crate::query::QueryParamError;
use crate::task_coordinates::ResolvedScope;
use crate::task_scope::MapIndex;

const DEFAULT_SORT_MILLIS: i128 = 946_684_800_000;
const SORT_KEY_OFFSET: i128 = 10_000_000;
/// `HEAP_DUMP_SIZE`: how many parsed lines the merge holds before it emits the older half.
const HEAP_DUMP_SIZE: usize = 5000;
/// Response bytes gathered before a chunk is sent.
const CHUNK_BYTES: usize = 64 * 1024;
#[derive(Debug)]
struct RunInfo {
    log_template_id: Option<i32>,
    logical_date: Option<DateTime<Utc>>,
    run_after: Option<DateTime<Utc>>,
    data_interval_start: Option<DateTime<Utc>>,
    data_interval_end: Option<DateTime<Utc>>,
    ti_id: String,
    state: Option<String>,
    hostname: Option<String>,
    executor: Option<String>,
    /// The triggerer job of the try's trigger (`TaskInstance.triggerer_job`), when the job row
    /// exists.
    triggerer_job: Option<TriggererJob>,
    region_id: Uuid,
    region_index: i32,
    updated_at: Option<DateTime<Utc>>,
    /// `ti.dag_version_id or run.created_dag_version_id`, the Dag that classifies regions.
    version: Option<Uuid>,
}

#[derive(Debug)]
struct TriggererJob {
    id: i64,
    hostname: Option<String>,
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
               dr.data_interval_start, dr.data_interval_end, ti.id::text as ti_id,
               ti.state, ti.hostname, ti.executor,
               tj.id::bigint as triggerer_id, tj.hostname as triggerer_hostname,
               ti.region_id::text as region_id, ti.region_index, ti.try_number,
               ti.updated_at,
               coalesce(ti.dag_version_id, dr.created_dag_version_id)::text as version
          from task_instance ti
          join dag_run dr on dr.dag_id = ti.dag_id and dr.run_id = ti.run_id
          left join trigger t on t.id = ti.trigger_id
          left join job tj on tj.id = t.triggerer_id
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
    let triggerer_job = row
        .try_get::<Option<i64>, _>("triggerer_id")?
        .map(|id| {
            Ok::<_, sqlx::Error>(TriggererJob {
                id,
                hostname: row.try_get("triggerer_hostname")?,
            })
        })
        .transpose()?;
    Ok(Some(RunInfo {
        log_template_id: row.try_get("log_template_id")?,
        logical_date: row.try_get("logical_date")?,
        run_after: row.try_get("run_after")?,
        data_interval_start: row.try_get("data_interval_start")?,
        data_interval_end: row.try_get("data_interval_end")?,
        ti_id: row.try_get("ti_id")?,
        state: row.try_get("state")?,
        hostname: row.try_get("hostname")?,
        executor: row.try_get("executor")?,
        triggerer_job,
        region_id: Uuid::parse_str(&row.try_get::<String, _>("region_id")?)
            .map_err(|err| sqlx::Error::Decode(Box::new(err)))?,
        region_index: row.try_get("region_index")?,
        updated_at: row.try_get("updated_at")?,
        version: row
            .try_get::<Option<String>, _>("version")?
            .and_then(|id| Uuid::parse_str(&id).ok()),
    }))
}

fn logs_folder() -> String {
    airflow_config::get("logging", "base_log_folder").unwrap_or_else(|| "/opt/airflow/logs".into())
}

/// The folder shown in the source group; the hybrid reads a host folder but answers the
/// container's path so the body matches the reference (ADR-073).
fn display_folder() -> String {
    std::env::var("RUST_LOG_DISPLAY_FOLDER").unwrap_or_else(|_| logs_folder())
}

/// `render_task_log_filename` (`utils/log/task_log_address.py`) for one try, with its regional
/// address (ADR-073). The renderer is shared with the triggerer, which writes the trigger log
/// next to this path.
async fn relative_path(
    pool: &PgPool,
    template: &str,
    info: &RunInfo,
    dag_id: &str,
    run_id: &str,
    task_id: &str,
    try_number: i32,
) -> Result<String, String> {
    crate::task_log_path::render(
        pool,
        template,
        &crate::task_log_path::TaskLogAddress {
            dag_id,
            run_id,
            task_id,
            try_number,
            ti_id: Some(info.ti_id.as_str()),
            logical_date: info.logical_date,
            run_after: info.run_after,
            data_interval_start: info.data_interval_start,
            data_interval_end: info.data_interval_end,
            version: info.version,
            region_id: info.region_id,
            region_index: info.region_index,
        },
    )
    .await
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

/// The route's own pydantic error for `externalLogUrl`: `try_number` is a `PositiveInt`.
fn external_route_errors(raw_try_number: &str) -> Vec<QueryParamError> {
    match raw_try_number.parse::<i32>() {
        Err(_) => vec![crate::query::path_int_parsing("try_number", raw_try_number)],
        Ok(value) if value <= 0 => {
            let mut error = QueryParamError::new(
                "try_number",
                raw_try_number,
                "Input should be greater than 0",
                "greater_than",
            )
            .with_ctx(json!({ "gt": 0 }));
            error.loc = Box::new(vec![json!("path"), json!("try_number")]);
            vec![error]
        }
        Ok(_) => Vec::new(),
    }
}

fn query_token(query: &str) -> Option<String> {
    query_value(query, "token").filter(|value| !value.is_empty())
}

fn query_full_content(query: &str) -> bool {
    query_bool(query, "full_content")
        .ok()
        .flatten()
        .unwrap_or(false)
}

/// The API's signing key: `api.secret_key`, or the per-process key 3.4.0 generates on first use.
fn app_secret() -> String {
    static FALLBACK: OnceLock<String> = OnceLock::new();
    airflow_config::secret("api", "secret_key").unwrap_or_else(|| {
        FALLBACK
            .get_or_init(|| uuid::Uuid::new_v4().simple().to_string())
            .clone()
    })
}

/// Python truthiness of a decoded JSON value (`metadata.get(...)`).
fn python_truthy(value: &Value) -> bool {
    match value {
        Value::Null => false,
        Value::Bool(flag) => *flag,
        Value::Number(number) => number.as_i64().map_or_else(
            || number.as_f64().is_some_and(|value| value != 0.0),
            |value| value != 0,
        ),
        Value::String(text) => !text.is_empty(),
        Value::Array(items) => !items.is_empty(),
        Value::Object(map) => !map.is_empty(),
    }
}

fn log_pos_of(value: &Value) -> Option<usize> {
    value.as_u64().and_then(|value| usize::try_from(value).ok())
}

struct RequestMetadata {
    map: Map<String, Value>,
    log_pos: Option<usize>,
}

/// The route's metadata dict: the decoded `?token`, then `download_logs` set to `full_content`.
/// The map keeps Python insertion order because the NDJSON header token encodes it.
fn request_metadata(
    secret: &str,
    token: Option<&str>,
    full_content: bool,
) -> Result<RequestMetadata, crate::dag_list::LoadError> {
    let mut map = match token {
        Some(token) => match crate::dag_list::url_safe_loads(secret, token)? {
            Value::Object(map) => map,
            _ => return Err(crate::dag_list::LoadError::BadPayload),
        },
        None => Map::new(),
    };
    let mut full_content = full_content;
    if map.get("download_logs").is_some_and(python_truthy) {
        full_content = true;
    }
    map.insert("download_logs".into(), Value::Bool(full_content));
    let log_pos = match map.get("log_pos") {
        Some(value) => Some(log_pos_of(value).ok_or(crate::dag_list::LoadError::BadPayload)?),
        None => None,
    };
    Ok(RequestMetadata { map, log_pos })
}

/// Whether a `?token` decodes to metadata the local reader serves natively. A bad signature is
/// still native (the route's 400); a validly signed payload of another shape proxies.
fn token_supported(secret: &str, token: &str) -> bool {
    match crate::dag_list::url_safe_loads(secret, token) {
        Ok(Value::Object(map)) => map
            .get("log_pos")
            .is_none_or(|value| log_pos_of(value).is_some()),
        Err(crate::dag_list::LoadError::BadSignature) => true,
        _ => false,
    }
}

/// The `Airflow-Continuation-Token` header 3.4.0 sends on an NDJSON response: the route's initial
/// metadata dict when `end_of_log` is false/missing. The header is computed before the response
/// generator consumes the stream (`log.py:158-166`).
fn initial_continuation(secret: &str, metadata: &Map<String, Value>) -> Option<String> {
    if metadata.get("end_of_log").is_some_and(python_truthy) {
        return None;
    }
    Some(crate::dag_list::url_safe_dumps(
        secret,
        &Value::Object(metadata.clone()).to_string(),
    ))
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
        // `conf.getint` raises for these, and 3.4.0 prints that error as the served-log source.
        && crate::served_logs::config_valid()
}

/// The route's `TaskScopeDep`, in FastAPI's order: the dependency's own pydantic errors join the
/// route's; once its parameters parse, its checks and the resolver answer first, then the route's
/// errors (`try_number`, `full_content`).
async fn scope_with_route(
    dag_id: &str,
    run_id: &str,
    task_id: &str,
    query: &str,
    route: Vec<QueryParamError>,
) -> Result<ResolvedScope, crate::task_scope::Error> {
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

pub async fn scope(
    dag_id: &str,
    run_id: &str,
    task_id: &str,
    raw_try_number: &str,
    query: &str,
) -> Result<ResolvedScope, crate::task_scope::Error> {
    let route = route_errors(raw_try_number, query);
    scope_with_route(dag_id, run_id, task_id, query, route).await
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
    if !config_supported() {
        return false;
    }
    if let Some(token) = query_token(query)
        && !token_supported(&app_secret(), &token)
    {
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
    // A running try's executor may serve its own logs.
    if info.state.as_deref() == Some("running") && !executor_without_logs(info.executor.as_deref())
    {
        return false;
    }
    if try_number == 0 {
        return true;
    }
    let Ok(Some(filename)) = crate::task_log_path::template(pool, info.log_template_id).await
    else {
        return false;
    };
    if !crate::log_template::supported(&filename) {
        return false;
    }
    // A template that does not render keeps the reference's answer.
    relative_path(pool, &filename, &info, dag_id, run_id, task_id, try_number)
        .await
        .is_ok()
}

/// `ExecutorLoader.lookup_executor_name_by_str` over the global `[core] executor` list: the class
/// path a try loads (`None` means the first configured executor). A malformed config or an
/// executor that is not configured returns `None`; the reference raises there.
fn resolve_executor(executor: Option<&str>, configured: &str) -> Option<String> {
    let names =
        airflow_config::executor::parse_executor_names(configured, airflow_config::multi_team())
            .ok()?;
    let executor = executor.filter(|name| !name.is_empty() && *name != "_default_executor");
    airflow_config::executor::resolve_executor_name(executor, None, &names)
        .ok()
        .map(|name| name.module_path)
}

/// Executors whose `get_task_log` is the base class's empty answer, so 3.4.0 reads the worker's
/// log server for a running try. Under multi-team the executor depends on the team: declined.
fn executor_without_logs(executor: Option<&str>) -> bool {
    if airflow_config::multi_team() {
        return false;
    }
    let configured = airflow_config::executor::configured();
    resolve_executor(executor, &configured).is_some_and(|path| {
        path == airflow_config::executor::LOCAL_EXECUTOR_PATH
            || path == airflow_config::executor::CELERY_EXECUTOR_PATH
    })
}

/// The local matches of a try's log, as `(shown sources, open files)` (`_read_from_local`).
async fn read_local(relative: String) -> crate::served_logs::Served {
    tokio::task::spawn_blocking(move || {
        let path = PathBuf::from(logs_folder()).join(&relative);
        let shown = PathBuf::from(display_folder()).join(&relative);
        let (sources, contents) = matching_files(&path)
            .into_iter()
            .filter_map(|(file, resolved)| {
                let content = File::open(resolved).ok()?;
                if content.metadata().ok()?.is_dir() {
                    return None;
                }
                let source = shown
                    .with_file_name(file.file_name()?)
                    .to_string_lossy()
                    .into_owned();
                Some((source, content))
            })
            .unzip();
        crate::served_logs::Served { sources, contents }
    })
    .await
    .expect("local log listing")
}

/// `remote_logging` decides whether `externalLogUrl` has a handler that can answer.
pub fn external_supported() -> bool {
    !config_true("logging", "remote_logging")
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

/// `_create_sort_key`, then what `heapq` compares on a tie (the line's own timestamp), then the
/// file and arrival order.
type SortKey = (i128, i64, usize, u64);

struct Entry {
    key: SortKey,
    message: Message,
}

impl PartialEq for Entry {
    fn eq(&self, other: &Self) -> bool {
        self.key == other.key
    }
}

impl Eq for Entry {}

impl PartialOrd for Entry {
    fn partial_cmp(&self, other: &Self) -> Option<std::cmp::Ordering> {
        Some(self.cmp(other))
    }
}

impl Ord for Entry {
    fn cmp(&self, other: &Self) -> std::cmp::Ordering {
        self.key.cmp(&other.key)
    }
}

/// `_log_stream_to_parsed_log_stream`: one file's lines. The line index and the sticky timestamp
/// are per file.
struct Parsed<R> {
    reader: R,
    file: usize,
    line: Vec<u8>,
    index: i128,
    running: Option<DateTime<Utc>>,
    next: Option<DateTime<Utc>>,
}

impl<R: BufRead> Parsed<R> {
    /// The next non-empty line with `_create_sort_key`; a read error ends the file.
    fn read(&mut self) -> Option<(i128, Message)> {
        loop {
            self.line.clear();
            if self.reader.read_until(b'\n', &mut self.line).ok()? == 0 {
                return None;
            }
            let index = self.index;
            self.index += 1;
            let line = self.line.strip_suffix(b"\n").unwrap_or(&self.line);
            if line.is_empty() {
                continue;
            }
            let line = String::from_utf8_lossy(line);
            let message = match structured(&line) {
                Some(message) => {
                    if let Some(timestamp) = message.timestamp {
                        self.running = Some(timestamp);
                    }
                    message
                }
                None => {
                    if let Some(timestamp) = line_timestamp(&line) {
                        self.next = Some(timestamp);
                    }
                    if self.next.is_some() {
                        self.running = self.next;
                    }
                    Message {
                        timestamp: self.next,
                        timestamp_set: true,
                        event: line.into_owned(),
                        extras: Vec::new(),
                    }
                }
            };
            let millis = self
                .running
                .map_or(DEFAULT_SORT_MILLIS, |when| when.timestamp_millis() as i128);
            return Some((millis * SORT_KEY_OFFSET + index, message));
        }
    }
}

/// `_interleave_logs`: one line of each file per round into a heap, which emits its older half
/// when full, so a log is never held whole; identical neighbours are dropped.
struct Merge<R> {
    streams: Vec<Parsed<R>>,
    heap: BinaryHeap<Reverse<Entry>>,
    flush: usize,
    last: Option<Message>,
    arrived: u64,
}

impl<R: BufRead> Merge<R> {
    fn new(readers: impl IntoIterator<Item = R>) -> Self {
        let streams = readers
            .into_iter()
            .enumerate()
            .map(|(file, reader)| Parsed {
                reader,
                file,
                line: Vec::new(),
                index: 0,
                running: None,
                next: None,
            })
            .collect();
        Merge {
            streams,
            heap: BinaryHeap::new(),
            flush: 0,
            last: None,
            arrived: 0,
        }
    }
}

impl<R: BufRead> Iterator for Merge<R> {
    type Item = Message;

    fn next(&mut self) -> Option<Message> {
        loop {
            if self.flush > 0 {
                self.flush -= 1;
                let Reverse(Entry { key, message }) = self.heap.pop()?;
                let default_timestamp = key.0.div_euclid(SORT_KEY_OFFSET) == DEFAULT_SORT_MILLIS;
                let duplicate = !default_timestamp
                    && self.last.as_ref().is_some_and(|last| last.equals(&message));
                if !duplicate {
                    self.last = Some(message.clone());
                    return Some(message);
                }
            } else if !self.streams.is_empty() {
                let (heap, arrived) = (&mut self.heap, &mut self.arrived);
                self.streams.retain_mut(|stream| {
                    let Some((sort_key, message)) = stream.read() else {
                        return false;
                    };
                    let own = message
                        .timestamp
                        .map_or(DEFAULT_SORT_MILLIS as i64 * 1000, |when| {
                            when.timestamp_micros()
                        });
                    *arrived += 1;
                    heap.push(Reverse(Entry {
                        key: (sort_key, own, stream.file, *arrived),
                        message,
                    }));
                    true
                });
                if self.heap.len() >= HEAP_DUMP_SIZE {
                    self.flush = HEAP_DUMP_SIZE / 2;
                }
            } else if self.heap.is_empty() {
                return None;
            } else {
                self.flush = self.heap.len();
            }
        }
    }
}

/// The body of an answer, written as the log is read.
struct Render<I> {
    /// The source group, or the no-log messages.
    header: std::vec::IntoIter<Message>,
    log: I,
    ndjson: bool,
    /// Log lines still to skip (`log_pos`).
    skip: usize,
    /// Log lines read, the next `log_pos`.
    total: usize,
    /// The key that signs the JSON continuation token, while the try is live.
    token_secret: Option<String>,
    started: bool,
    first: bool,
    done: bool,
}

impl<I: Iterator<Item = Message>> Render<I> {
    fn new(header: Vec<Message>, log: I, ndjson: bool) -> Self {
        Render {
            header: header.into_iter(),
            log,
            ndjson,
            skip: 0,
            total: 0,
            token_secret: None,
            started: false,
            first: true,
            done: false,
        }
    }

    fn message(&mut self) -> Option<Message> {
        if let Some(message) = self.header.next() {
            return Some(message);
        }
        loop {
            let message = self.log.next()?;
            self.total += 1;
            if self.skip == 0 {
                return Some(message);
            }
            self.skip -= 1;
        }
    }

    fn chunk(&mut self) -> Option<String> {
        if self.done {
            return None;
        }
        let mut chunk = String::new();
        if !self.started && !self.ndjson {
            chunk.push_str(r#"{"content":["#);
        }
        self.started = true;
        while chunk.len() < CHUNK_BYTES {
            let Some(message) = self.message() else {
                self.done = true;
                if !self.ndjson {
                    let token = self.token_secret.as_deref().map(|secret| {
                        let out = json!({ "end_of_log": false, "log_pos": self.total }).to_string();
                        crate::dag_list::url_safe_dumps(secret, &out)
                    });
                    chunk.push_str(r#"],"continuation_token":"#);
                    chunk.push_str(&json!(token).to_string());
                    chunk.push('}');
                }
                break;
            };
            if self.ndjson {
                chunk.push_str(&message.ndjson());
                chunk.push('\n');
            } else {
                if !self.first {
                    chunk.push(',');
                }
                chunk.push_str(&message.to_value(false).to_string());
                self.first = false;
            }
        }
        (!chunk.is_empty()).then_some(chunk)
    }
}

/// The response body, a chunk at a time; an `Err` means it is incomplete.
pub type Body = mpsc::Receiver<std::io::Result<String>>;

/// Reads and renders on the blocking pool; no thread is held while the client catches up.
fn send<I: Iterator<Item = Message> + Send + 'static>(mut render: Render<I>) -> Body {
    let (sender, body) = mpsc::channel(1);
    tokio::spawn(async move {
        loop {
            let step = tokio::task::spawn_blocking(move || {
                let chunk = render.chunk();
                (render, chunk)
            });
            match step.await {
                Ok((again, Some(chunk))) => {
                    if sender.send(Ok(chunk)).await.is_err() {
                        break;
                    }
                    render = again;
                }
                Ok((_, None)) => break,
                Err(err) => {
                    let _ = sender.send(Err(std::io::Error::other(err))).await;
                    break;
                }
            }
        }
    });
    body
}

pub struct Answer {
    pub content_type: &'static str,
    pub body: Body,
    /// The `Airflow-Continuation-Token` response header on NDJSON answers.
    pub header_token: Option<String>,
}

impl Answer {
    fn new<I: Iterator<Item = Message> + Send + 'static>(
        render: Render<I>,
        header_token: Option<String>,
    ) -> Self {
        Answer {
            content_type: if render.ndjson {
                "application/x-ndjson"
            } else {
                "application/json"
            },
            body: send(render),
            header_token,
        }
    }

    /// The whole body, for a caller that needs one string.
    pub async fn text(mut self) -> std::io::Result<String> {
        let mut text = String::new();
        while let Some(chunk) = self.body.recv().await {
            text.push_str(&chunk?);
        }
        Ok(text)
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
    pub const BAD_SIGNATURE: &'static str =
        r#"{"detail":"Bad Signature. Please use only the tokens provided by the API."}"#;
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

/// The `logs/{try_number}` body; `Err(status, body)` on the route's own errors. `query` carries
/// `token` (continuation metadata) and `full_content` (the `download_logs` flag in the NDJSON
/// header token).
#[expect(clippy::too_many_arguments)]
pub async fn read(
    dag_id: &str,
    run_id: &str,
    task_id: &str,
    raw_try_number: &str,
    map_index: i32,
    region_id: Option<Uuid>,
    ndjson: bool,
    query: &str,
) -> Result<Answer, (u16, String)> {
    let Ok(try_number) = raw_try_number.parse::<i32>() else {
        return Err((422, Errors::path_int("try_number", raw_try_number)));
    };
    if try_number < 0 {
        return Err((422, Errors::non_negative("try_number", raw_try_number)));
    }
    let secret = app_secret();
    let metadata = match request_metadata(
        &secret,
        query_token(query).as_deref(),
        query_full_content(query),
    ) {
        Ok(metadata) => metadata,
        Err(crate::dag_list::LoadError::BadSignature | crate::dag_list::LoadError::BadPayload) => {
            return Err((400, Errors::BAD_SIGNATURE.to_string()));
        }
    };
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
        let header_token = ndjson
            .then(|| initial_continuation(&secret, &metadata.map))
            .flatten();
        let render = Render::new(no_log_messages(&info), std::iter::empty(), ndjson);
        return Ok(Answer::new(render, header_token));
    }
    let filename = crate::task_log_path::template(pool, info.log_template_id)
        .await
        .map_err(|err| (500, json!({ "detail": err.to_string() }).to_string()))?
        .ok_or((
            500,
            json!({ "detail": "No log_template entry found" }).to_string(),
        ))?;
    let relative = relative_path(pool, &filename, &info, dag_id, run_id, task_id, try_number)
        .await
        .map_err(|err| (500, json!({ "detail": err }).to_string()))?;
    // `FileTaskHandler._read`: the local files, then the worker's or triggerer's log server for a
    // running or deferred try, or for a finished one (or one waiting to retry) without a local
    // file.
    let mut read = read_local(relative.clone()).await;
    let state = info.state.as_deref();
    let live = matches!(state, Some("running" | "deferred"));
    let finished = !matches!(
        state,
        None | Some("scheduled" | "queued" | "restarting" | "awaiting_input")
    );
    if live || (finished && read.sources.is_empty()) {
        let served = match &info.triggerer_job {
            Some(job) => {
                crate::served_logs::read(
                    crate::served_logs::Server::Trigger {
                        hostname: job.hostname.as_deref(),
                        job_id: job.id,
                    },
                    info.hostname.as_deref(),
                    &relative,
                    read_local(relative.clone()),
                )
                .await
            }
            None => {
                crate::served_logs::read(
                    crate::served_logs::Server::Worker {
                        hostname: info.hostname.as_deref(),
                    },
                    info.hostname.as_deref(),
                    &relative,
                    read_local(relative.clone()),
                )
                .await
            }
        };
        read.sources.extend(served.sources);
        read.contents.extend(served.contents);
    }
    // `end_of_log` is false while the try runs or waits on a trigger: the JSON body then carries
    // the token to resume after `log_pos` lines (`file_task_handler.py` `_read`, `log.py`).
    // `read_log_stream` pops `log_pos` from the metadata dict before the handler runs, so NDJSON
    // always streams the full log and source group; only the JSON path resumes after `log_pos`.
    let skip = if ndjson { None } else { metadata.log_pos };
    let mut header = Vec::new();
    if skip.is_none() {
        header.push(Message::header("::group::Log message source details"));
        header.extend(read.sources.iter().map(|source| Message::header(source)));
        header.push(Message::header("::endgroup::"));
    }
    let header_token = ndjson
        .then(|| initial_continuation(&secret, &metadata.map))
        .flatten();
    let log = Merge::new(read.contents.into_iter().map(BufReader::new));
    let mut render = Render::new(header, log, ndjson);
    render.skip = skip.unwrap_or(0);
    render.token_secret = (live && !ndjson).then_some(secret);
    Ok(Answer::new(render, header_token))
}

/// `externalLogUrl/{try_number}` when the configured handler has no external link: `TaskScopeDep`
/// validation and resolution answer first, then the handler's 400.
pub async fn external(
    dag_id: &str,
    run_id: &str,
    task_id: &str,
    raw_try_number: &str,
    query: &str,
) -> Result<(), (u16, String)> {
    let route = external_route_errors(raw_try_number);
    match scope_with_route(dag_id, run_id, task_id, query, route).await {
        Err(err) => Err((err.status(), err.body())),
        Ok(_) => Err((400, Errors::NO_EXTERNAL.to_string())),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn messages(contents: &[&str]) -> Vec<Message> {
        Merge::new(contents.iter().map(|content| content.as_bytes())).collect()
    }

    fn body<I: Iterator<Item = Message>>(mut render: Render<I>) -> (String, usize) {
        let mut text = String::new();
        let mut chunks = 0;
        while let Some(chunk) = render.chunk() {
            text.push_str(&chunk);
            chunks += 1;
        }
        (text, chunks)
    }

    #[test]
    fn a_line_later_than_the_merge_window_stays_late() {
        let mut content: String = (0..6000)
            .map(|second| {
                format!(
                    "{{\"timestamp\":{},\"event\":\"{second}\"}}\n",
                    100 + second
                )
            })
            .collect();
        content.push_str("{\"timestamp\":1,\"event\":\"late\"}\n");
        let parsed = messages(&[&content]);
        assert_eq!(parsed.len(), 6001);
        assert_eq!(parsed[0].event, "0");
        // The older half left the heap before the line was read.
        assert_eq!(parsed[2500].event, "late");
    }

    #[test]
    fn the_json_body_is_written_in_chunks_and_resumes_after_log_pos() {
        let log: String = (0..3000).map(|line| format!("line {line}\n")).collect();
        let render = |skip| {
            let mut render = Render::new(Vec::new(), Merge::new([log.as_bytes()]), false);
            render.skip = skip;
            render.token_secret = Some("secret".to_string());
            body(render)
        };
        let (text, chunks) = render(0);
        assert!(chunks > 1);
        let value: Value = serde_json::from_str(&text).expect("json");
        assert_eq!(value["content"].as_array().map(Vec::len), Some(3000));
        let token = crate::dag_list::url_safe_dumps(
            "secret",
            &json!({ "end_of_log": false, "log_pos": 3000 }).to_string(),
        );
        assert_eq!(value["continuation_token"], json!(token));
        assert_eq!(
            render(3000).0,
            format!(r#"{{"content":[],"continuation_token":"{token}"}}"#)
        );
        let empty = Render::new(Vec::new(), std::iter::empty(), true);
        assert_eq!(body(empty), (String::new(), 0));
    }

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
    fn running_executor_resolution_follows_executor_loader() {
        use airflow_config::executor::{
            CELERY_EXECUTOR_PATH, KUBERNETES_EXECUTOR_PATH, LOCAL_EXECUTOR_PATH,
        };
        let local = Some(LOCAL_EXECUTOR_PATH.to_string());
        assert_eq!(resolve_executor(None, "LocalExecutor"), local);
        assert_eq!(
            resolve_executor(Some("LocalExecutor"), "LocalExecutor"),
            local
        );
        assert_eq!(
            resolve_executor(Some("LocalExecutor"), "LocalExecutor,KubernetesExecutor"),
            local
        );
        assert_eq!(
            resolve_executor(Some("CeleryExecutor"), "LocalExecutor,CeleryExecutor"),
            Some(CELERY_EXECUTOR_PATH.to_string())
        );
        assert_eq!(
            resolve_executor(Some("MyLocal"), "MyLocal:LocalExecutor"),
            local
        );
        assert_eq!(
            resolve_executor(Some("LocalExecutor"), "foo.LocalExecutor"),
            Some("foo.LocalExecutor".to_string())
        );
        assert_eq!(
            resolve_executor(
                Some("KubernetesExecutor"),
                "LocalExecutor,KubernetesExecutor"
            ),
            Some(KUBERNETES_EXECUTOR_PATH.to_string())
        );
        assert_eq!(
            resolve_executor(Some("CeleryExecutor"), "LocalExecutor"),
            None
        );
        assert_eq!(
            resolve_executor(None, "LocalExecutor;team=KubernetesExecutor"),
            local
        );
        assert_eq!(resolve_executor(None, "team=KubernetesExecutor"), None);
        // An explicitly empty value is the reference's mandatory-value error.
        assert_eq!(resolve_executor(None, ""), None);
    }

    #[test]
    fn the_continuation_token_is_itsdangerous_url_safe() {
        let metadata = json!({ "end_of_log": false, "log_pos": 7 }).to_string();
        assert_eq!(
            crate::dag_list::url_safe_dumps("secret", &metadata),
            "eyJlbmRfb2ZfbG9nIjpmYWxzZSwibG9nX3BvcyI6N30.32k-35PtidDnbTaDA3jfwCTVWFg"
        );
    }

    #[test]
    fn continuation_metadata_keeps_python_dict_order_for_the_ndjson_header() {
        let initial = request_metadata("secret", None, false).expect("metadata");
        assert_eq!(
            initial_continuation("secret", &initial.map).expect("header"),
            "eyJkb3dubG9hZF9sb2dzIjpmYWxzZX0.su7Mn2bYZbgvAPCr7xQTLuxmzeo"
        );
        let token =
            crate::dag_list::url_safe_dumps("secret", r#"{"end_of_log":false,"log_pos":3}"#);
        let decoded = request_metadata("secret", Some(&token), false).expect("metadata");
        assert_eq!(decoded.log_pos, Some(3));
        assert_eq!(
            initial_continuation("secret", &decoded.map).expect("header"),
            "eyJlbmRfb2ZfbG9nIjpmYWxzZSwibG9nX3BvcyI6MywiZG93bmxvYWRfbG9ncyI6ZmFsc2V9.SOliUh_rviJQlpwC59Jqewt188c"
        );
        let token = crate::dag_list::url_safe_dumps(
            "secret",
            r#"{"download_logs":true,"end_of_log":false,"log_pos":3}"#,
        );
        let decoded = request_metadata("secret", Some(&token), false).expect("metadata");
        assert_eq!(
            initial_continuation("secret", &decoded.map).expect("header"),
            "eyJkb3dubG9hZF9sb2dzIjp0cnVlLCJlbmRfb2ZfbG9nIjpmYWxzZSwibG9nX3BvcyI6M30.VbN7Lqb7lMAK-vnwGdrZl6_twuE"
        );
        assert_eq!(
            initial_continuation(
                "secret",
                &request_metadata("secret", None, true)
                    .expect("metadata")
                    .map
            )
            .expect("header"),
            crate::dag_list::url_safe_dumps("secret", r#"{"download_logs":true}"#)
        );
    }

    #[test]
    fn only_valid_signatures_or_supported_payloads_are_native_tokens() {
        assert!(token_supported("secret", "abc"));
        let valid = crate::dag_list::url_safe_dumps("secret", r#"{"log_pos":3}"#);
        assert!(token_supported("secret", &valid));
        let bad_pos = crate::dag_list::url_safe_dumps("secret", r#"{"log_pos":"x"}"#);
        assert!(!token_supported("secret", &bad_pos));
        let array = crate::dag_list::url_safe_dumps("secret", "[1]");
        assert!(!token_supported("secret", &array));
        let bad_payload = crate::dag_list::url_safe_dumps("secret", "not json");
        assert!(!token_supported("secret", &bad_payload));
    }

    #[test]
    fn external_route_try_number_is_positive() {
        let error = external_route_errors("0").remove(0).to_json();
        assert_eq!(error["type"], "greater_than");
        assert_eq!(error["loc"], json!(["path", "try_number"]));
        assert_eq!(error["ctx"], json!({ "gt": 0 }));
        assert_eq!(external_route_errors("x")[0].kind, "int_parsing");
        assert!(external_route_errors("1").is_empty());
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
