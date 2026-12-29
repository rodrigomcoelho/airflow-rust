//! Native clear endpoints: single-run clear, bulk clear and partition clear.
//!
//! Sources (Airflow 3.4.1): `core_api/routes/public/dag_run.py:324-510`,
//! `core_api/datamodels/dag_run.py:118-159,332-361`,
//! `core_api/services/public/dag_run.py:74-162`,
//! `models/taskinstance.py:437-700,1674-1804`,
//! `models/dagrun.py:2044-2112,2942-3060`, `serialization/definitions/dag.py:1064-1388`.

use std::collections::{HashMap, HashSet};

use chrono::{DateTime, Duration, NaiveDate, NaiveDateTime, TimeZone, Utc};
use serde_json::{Map, Value, json};
use sqlx::{PgPool, Postgres, Row, Transaction};
use uuid::Uuid;

use crate::api_error::{
    ApiError, datetime_error, extra_errors, field_error, model_error, parse_body, unprocessable,
};

const SENTINEL: &str = "00000000-0000-0000-0000-000000000000";
const UNFINISHED_TI_STATES: [&str; 8] = [
    "scheduled",
    "queued",
    "running",
    "restarting",
    "up_for_retry",
    "up_for_reschedule",
    "deferred",
    "awaiting_input",
];
const CLEAR_RUN_FIELDS: [&str; 5] = [
    "dry_run",
    "only_failed",
    "only_new",
    "run_on_latest_version",
    "note",
];
const BULK_FIELDS: [&str; 9] = [
    "partition_key",
    "partition_date_start",
    "partition_date_end",
    "dry_run",
    "only_failed",
    "only_new",
    "run_on_latest_version",
    "note",
    "dag_runs",
];
const BULK_ITEM_FIELDS: [&str; 4] = ["dag_run_id", "dag_id", "state", "note"];
const PARTITION_FIELDS: [&str; 6] = [
    "partition_key",
    "partition_date_start",
    "partition_date_end",
    "run_id",
    "clear_task_instances",
    "dry_run",
];
const BULK_STATES: [&str; 3] = ["queued", "success", "failed"];

fn internal(err: impl std::fmt::Display) -> ApiError {
    ApiError::Internal(err.to_string())
}

async fn pool() -> Result<&'static PgPool, ApiError> {
    airflow_db::pool()
        .await
        .ok_or_else(|| ApiError::Internal("database unavailable".to_string()))
}

// ---------------------------------------------------------------------------
// Pydantic-compatible body parsing
// ---------------------------------------------------------------------------

fn py_truthy(value: Option<&Value>) -> bool {
    match value {
        None | Some(Value::Null) => false,
        Some(Value::Bool(flag)) => *flag,
        Some(Value::Number(number)) => number.as_f64().is_some_and(|float| float != 0.0),
        Some(Value::String(text)) => !text.is_empty(),
        Some(Value::Array(items)) => !items.is_empty(),
        Some(Value::Object(map)) => !map.is_empty(),
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct PyDateTime {
    wall: NaiveDateTime,
    offset_secs: Option<i32>,
}

fn epoch_datetime(secs: f64) -> Option<PyDateTime> {
    if !secs.is_finite() || secs < -62_135_596_800.0 || secs > 253_402_300_799.0 {
        return None;
    }
    let whole = secs.floor();
    let fraction = secs - whole;
    let mut instant = chrono::DateTime::<Utc>::from_timestamp(whole as i64, 0)?;
    let nanos = (fraction * 1_000_000_000.0).round() as i64;
    instant += Duration::nanoseconds(nanos);
    Some(PyDateTime {
        wall: instant.naive_utc(),
        offset_secs: Some(0),
    })
}

fn parse_pydatetime(value: &Value, field: &str, errors: &mut Vec<Value>) -> Option<PyDateTime> {
    match value {
        Value::String(text) => {
            if let Ok(dt) = DateTime::parse_from_rfc3339(text) {
                return Some(PyDateTime {
                    wall: dt.naive_local(),
                    offset_secs: Some(dt.offset().local_minus_utc()),
                });
            }
            for format in [
                "%Y-%m-%dT%H:%M:%S%.f",
                "%Y-%m-%d %H:%M:%S%.f",
                "%Y-%m-%dT%H:%M",
                "%Y-%m-%d %H:%M",
            ] {
                if let Ok(naive) = NaiveDateTime::parse_from_str(text, format) {
                    return Some(PyDateTime {
                        wall: naive,
                        offset_secs: None,
                    });
                }
            }
            if let Ok(date) = NaiveDate::parse_from_str(text, "%Y-%m-%d")
                && let Some(naive) = date.and_hms_opt(0, 0, 0)
            {
                return Some(PyDateTime {
                    wall: naive,
                    offset_secs: None,
                });
            }
            if let Ok(secs) = text.trim().parse::<f64>()
                && let Some(dt) = epoch_datetime(secs)
            {
                return Some(dt);
            }
            errors.push(datetime_error(field, value));
            None
        }
        Value::Number(number) => {
            let Some(secs) = number.as_f64() else {
                errors.push(field_error(
                    "datetime_type",
                    field,
                    "Input should be a valid datetime",
                    value,
                ));
                return None;
            };
            if let Some(dt) = epoch_datetime(secs) {
                return Some(dt);
            }
            let message = if secs > 253_402_300_799.0 {
                "dates after 9999 are not supported as unix timestamps"
            } else {
                "dates before 1 are not supported as unix timestamps"
            };
            errors.push(json!({
                "type": "datetime_parsing",
                "loc": ["body", field],
                "msg": "Input should be a valid datetime",
                "input": secs,
                "ctx": { "error": message },
            }));
            None
        }
        _ => {
            errors.push(field_error(
                "datetime_type",
                field,
                "Input should be a valid datetime",
                value,
            ));
            None
        }
    }
}

impl PyDateTime {
    fn instant(&self) -> DateTime<Utc> {
        match self.offset_secs {
            Some(offset) => Utc.from_utc_datetime(&(self.wall - Duration::seconds(offset as i64))),
            None => Utc.from_utc_datetime(&self.wall),
        }
    }

    fn localize(&self, timetable: &airflow_timetable::Timetable) -> DateTime<Utc> {
        timetable.localize_partition_wall(self.wall, self.instant())
    }
}

enum BoolIssue {
    Type,
    Parsing,
}

fn parse_bool_value(value: &Value) -> Result<bool, BoolIssue> {
    match value {
        Value::Bool(flag) => Ok(*flag),
        Value::Number(number) => {
            if let Some(integer) = number.as_i64() {
                match integer {
                    0 => Ok(false),
                    1 => Ok(true),
                    _ => Err(BoolIssue::Parsing),
                }
            } else if let Some(float) = number.as_f64() {
                if float == 0.0 {
                    Ok(false)
                } else if float == 1.0 {
                    Ok(true)
                } else {
                    Err(BoolIssue::Parsing)
                }
            } else {
                Err(BoolIssue::Parsing)
            }
        }
        Value::String(text) => match text.to_ascii_lowercase().as_str() {
            "1" | "on" | "t" | "true" | "y" | "yes" => Ok(true),
            "0" | "off" | "f" | "false" | "n" | "no" => Ok(false),
            _ => Err(BoolIssue::Parsing),
        },
        _ => Err(BoolIssue::Type),
    }
}

fn push_bool_error(errors: &mut Vec<Value>, name: &str, value: &Value, issue: BoolIssue) {
    match issue {
        BoolIssue::Type => errors.push(field_error(
            "bool_type",
            name,
            "Input should be a valid boolean",
            value,
        )),
        BoolIssue::Parsing => errors.push(field_error(
            "bool_parsing",
            name,
            "Input should be a valid boolean, unable to interpret input",
            value,
        )),
    }
}

fn parse_bool_field(
    body: &Map<String, Value>,
    name: &str,
    default: bool,
    errors: &mut Vec<Value>,
) -> bool {
    match body.get(name) {
        None => default,
        Some(value) => match parse_bool_value(value) {
            Ok(flag) => flag,
            Err(issue) => {
                push_bool_error(errors, name, value, issue);
                default
            }
        },
    }
}

fn parse_optional_bool_field(
    body: &Map<String, Value>,
    name: &str,
    errors: &mut Vec<Value>,
) -> Option<bool> {
    match body.get(name) {
        None | Some(Value::Null) => None,
        Some(value) => match parse_bool_value(value) {
            Ok(flag) => Some(flag),
            Err(issue) => {
                push_bool_error(errors, name, value, issue);
                None
            }
        },
    }
}

fn parse_optional_text_field(
    body: &Map<String, Value>,
    name: &str,
    errors: &mut Vec<Value>,
) -> Option<String> {
    match body.get(name) {
        None | Some(Value::Null) => None,
        Some(Value::String(text)) => Some(text.clone()),
        Some(value) => {
            errors.push(field_error(
                "string_type",
                name,
                "Input should be a valid string",
                value,
            ));
            None
        }
    }
}

fn check_note_length(
    errors: &mut Vec<Value>,
    loc: Value,
    note: &Option<String>,
    input: Option<&Value>,
) {
    if let Some(note) = note
        && note.chars().count() > 1000
    {
        errors.push(json!({
            "type": "string_too_long",
            "loc": loc,
            "msg": "String should have at most 1000 characters",
            "input": input.cloned().unwrap_or_else(|| json!(note)),
            "ctx": { "max_length": 1000 },
        }));
    }
}

#[derive(Debug)]
struct ClearRunBody {
    dry_run: bool,
    only_failed: bool,
    only_new: bool,
    run_on_latest_version: Option<bool>,
    note: Option<String>,
}

fn parse_clear_run(bytes: &[u8]) -> Result<ClearRunBody, ApiError> {
    let body = parse_body(bytes)?;
    if py_truthy(body.get("only_new")) && py_truthy(body.get("only_failed")) {
        return Err(unprocessable(vec![model_error(
            "only_new and only_failed are mutually exclusive",
            &Value::Object(body),
            false,
        )]));
    }
    let mut errors = Vec::new();
    let dry_run = parse_bool_field(&body, "dry_run", true, &mut errors);
    let only_failed = parse_bool_field(&body, "only_failed", false, &mut errors);
    let only_new = parse_bool_field(&body, "only_new", false, &mut errors);
    let run_on_latest_version =
        parse_optional_bool_field(&body, "run_on_latest_version", &mut errors);
    let note = parse_optional_text_field(&body, "note", &mut errors);
    check_note_length(
        &mut errors,
        json!(["body", "note"]),
        &note,
        body.get("note"),
    );
    errors.extend(extra_errors(&body, &CLEAR_RUN_FIELDS));
    if !errors.is_empty() {
        return Err(unprocessable(errors));
    }
    Ok(ClearRunBody {
        dry_run,
        only_failed,
        only_new,
        run_on_latest_version,
        note,
    })
}

#[derive(Debug)]
struct BulkItem {
    dag_run_id: String,
    dag_id: Option<String>,
}

#[derive(Debug)]
struct BulkBody {
    partition_key: Option<String>,
    partition_date_start: Option<PyDateTime>,
    partition_date_end: Option<PyDateTime>,
    dry_run: bool,
    only_failed: bool,
    only_new: bool,
    run_on_latest_version: Option<bool>,
    note: Option<String>,
    dag_runs: Vec<BulkItem>,
}

fn parse_bulk_state(item: &Map<String, Value>, index: usize, errors: &mut Vec<Value>) {
    match item.get("state") {
        None | Some(Value::Null) => {}
        Some(Value::String(text)) if BULK_STATES.contains(&text.as_str()) => {}
        Some(value) => errors.push(json!({
            "type": "enum",
            "loc": ["body", "dag_runs", index, "state"],
            "msg": "Input should be 'queued', 'success' or 'failed'",
            "input": value,
            "ctx": { "expected": "'queued', 'success' or 'failed'" },
        })),
    }
}

fn parse_bulk_item(item: &Value, index: usize, errors: &mut Vec<Value>) -> Option<BulkItem> {
    let Value::Object(item_map) = item else {
        errors.push(json!({
            "type": "model_type",
            "loc": ["body", "dag_runs", index],
            "msg": "Input should be a valid dictionary or instance of BulkDAGRunBody",
            "input": item,
            "ctx": { "class_name": "BulkDAGRunBody" },
        }));
        return None;
    };
    let dag_run_id = match item_map.get("dag_run_id") {
        None => {
            errors.push(json!({
                "type": "missing",
                "loc": ["body", "dag_runs", index, "dag_run_id"],
                "msg": "Field required",
                "input": item,
            }));
            None
        }
        Some(Value::String(text)) => Some(text.clone()),
        Some(value) => {
            errors.push(json!({
                "type": "string_type",
                "loc": ["body", "dag_runs", index, "dag_run_id"],
                "msg": "Input should be a valid string",
                "input": value,
            }));
            None
        }
    };
    let dag_id = match item_map.get("dag_id") {
        None | Some(Value::Null) => None,
        Some(Value::String(text)) => Some(text.clone()),
        Some(value) => {
            errors.push(json!({
                "type": "string_type",
                "loc": ["body", "dag_runs", index, "dag_id"],
                "msg": "Input should be a valid string",
                "input": value,
            }));
            None
        }
    };
    parse_bulk_state(item_map, index, errors);
    let item_note = match item_map.get("note") {
        None | Some(Value::Null) => None,
        Some(Value::String(text)) => Some(text.clone()),
        Some(value) => {
            errors.push(json!({
                "type": "string_type",
                "loc": ["body", "dag_runs", index, "note"],
                "msg": "Input should be a valid string",
                "input": value,
            }));
            None
        }
    };
    if let Some(note) = &item_note
        && note.chars().count() > 1000
    {
        errors.push(json!({
            "type": "string_too_long",
            "loc": ["body", "dag_runs", index, "note"],
            "msg": "String should have at most 1000 characters",
            "input": item_map.get("note").and_then(Value::as_str).unwrap_or(note),
            "ctx": { "max_length": 1000 },
        }));
    }
    for (key, value) in item_map {
        if !BULK_ITEM_FIELDS.contains(&key.as_str()) {
            errors.push(json!({
                "type": "extra_forbidden",
                "loc": ["body", "dag_runs", index, key],
                "msg": "Extra inputs are not permitted",
                "input": value,
            }));
        }
    }
    dag_run_id.map(|dag_run_id| BulkItem { dag_run_id, dag_id })
}

fn parse_bulk_body(bytes: &[u8]) -> Result<BulkBody, ApiError> {
    let body = parse_body(bytes)?;
    if py_truthy(body.get("only_new")) && py_truthy(body.get("only_failed")) {
        return Err(unprocessable(vec![model_error(
            "only_new and only_failed are mutually exclusive",
            &Value::Object(body),
            false,
        )]));
    }
    let mut errors = Vec::new();
    let partition_key = parse_optional_text_field(&body, "partition_key", &mut errors);
    let partition_date_start = match body.get("partition_date_start") {
        None | Some(Value::Null) => None,
        Some(value) => parse_pydatetime(value, "partition_date_start", &mut errors),
    };
    let partition_date_end = match body.get("partition_date_end") {
        None | Some(Value::Null) => None,
        Some(value) => parse_pydatetime(value, "partition_date_end", &mut errors),
    };
    let dry_run = parse_bool_field(&body, "dry_run", true, &mut errors);
    let only_failed = parse_bool_field(&body, "only_failed", false, &mut errors);
    let only_new = parse_bool_field(&body, "only_new", false, &mut errors);
    let run_on_latest_version =
        parse_optional_bool_field(&body, "run_on_latest_version", &mut errors);
    let note = parse_optional_text_field(&body, "note", &mut errors);
    check_note_length(
        &mut errors,
        json!(["body", "note"]),
        &note,
        body.get("note"),
    );
    let mut dag_runs = Vec::new();
    match body.get("dag_runs") {
        None => {}
        Some(Value::Array(items)) => {
            for (index, item) in items.iter().enumerate() {
                if let Some(parsed) = parse_bulk_item(item, index, &mut errors) {
                    dag_runs.push(parsed);
                }
            }
        }
        Some(value) => {
            errors.push(field_error(
                "list_type",
                "dag_runs",
                "Input should be a valid list",
                value,
            ));
        }
    }
    errors.extend(extra_errors(&body, &BULK_FIELDS));
    if !errors.is_empty() {
        return Err(unprocessable(errors));
    }
    let dag_mode = !dag_runs.is_empty();
    let key_mode = partition_key.is_some();
    let window_mode = partition_date_start.is_some() || partition_date_end.is_some();
    let modes = dag_mode as u8 + key_mode as u8 + window_mode as u8;
    if modes != 1 {
        return Err(unprocessable(vec![model_error(
            "Exactly one of dag_runs (non-empty), partition_key, or a partition date window (partition_date_start / partition_date_end) must be provided.",
            &Value::Object(body),
            false,
        )]));
    }
    if let (Some(start), Some(end)) = (partition_date_start, partition_date_end)
        && start.instant() > end.instant()
    {
        return Err(unprocessable(vec![model_error(
            "partition_date_start must be on or before partition_date_end.",
            &Value::Object(body),
            false,
        )]));
    }
    Ok(BulkBody {
        partition_key,
        partition_date_start,
        partition_date_end,
        dry_run,
        only_failed,
        only_new,
        run_on_latest_version,
        note,
        dag_runs,
    })
}

#[derive(Debug)]
struct ClearPartitionsBody {
    partition_key: Option<String>,
    partition_date_start: Option<PyDateTime>,
    partition_date_end: Option<PyDateTime>,
    run_id: Option<String>,
    clear_task_instances: bool,
    dry_run: bool,
}

fn parse_clear_partitions(bytes: &[u8]) -> Result<ClearPartitionsBody, ApiError> {
    let body = parse_body(bytes)?;
    let mut errors = Vec::new();
    let partition_key = parse_optional_text_field(&body, "partition_key", &mut errors);
    let partition_date_start = match body.get("partition_date_start") {
        None | Some(Value::Null) => None,
        Some(value) => parse_pydatetime(value, "partition_date_start", &mut errors),
    };
    let partition_date_end = match body.get("partition_date_end") {
        None | Some(Value::Null) => None,
        Some(value) => parse_pydatetime(value, "partition_date_end", &mut errors),
    };
    let run_id = parse_optional_text_field(&body, "run_id", &mut errors);
    let clear_task_instances = parse_bool_field(&body, "clear_task_instances", false, &mut errors);
    let dry_run = parse_bool_field(&body, "dry_run", true, &mut errors);
    errors.extend(extra_errors(&body, &PARTITION_FIELDS));
    if !errors.is_empty() {
        return Err(unprocessable(errors));
    }
    let run_mode = run_id.is_some();
    let key_mode = partition_key.is_some();
    let window_mode = partition_date_start.is_some() || partition_date_end.is_some();
    let modes = run_mode as u8 + key_mode as u8 + window_mode as u8;
    if modes != 1 {
        return Err(unprocessable(vec![model_error(
            "Exactly one of run_id, partition_key, or a partition date window (partition_date_start / partition_date_end) must be provided.",
            &Value::Object(body),
            false,
        )]));
    }
    if let (Some(start), Some(end)) = (partition_date_start, partition_date_end)
        && start.instant() > end.instant()
    {
        return Err(unprocessable(vec![model_error(
            "partition_date_start must be on or before partition_date_end.",
            &Value::Object(body),
            false,
        )]));
    }
    Ok(ClearPartitionsBody {
        partition_key,
        partition_date_start,
        partition_date_end,
        run_id,
        clear_task_instances,
        dry_run,
    })
}

// ---------------------------------------------------------------------------
// Public parse_bulk_clear compatibility shape
// ---------------------------------------------------------------------------

#[derive(Debug)]
pub struct BulkClear {
    pub entries: Vec<(String, String)>,
    pub note: Option<String>,
    pub dry_run: bool,
    pub only_failed: bool,
    pub only_new: bool,
}

fn resolve_bulk_entries(
    url_dag_id: &str,
    body: &BulkBody,
) -> Result<Vec<(String, String)>, ApiError> {
    if body.dag_runs.is_empty() {
        return Ok(Vec::new());
    }
    let wildcard = url_dag_id == "~";
    let mut entries = Vec::new();
    let mut seen = HashSet::new();
    for item in &body.dag_runs {
        let entry_dag = item.dag_id.as_deref().filter(|dag_id| !dag_id.is_empty());
        let dag_id = if wildcard {
            match entry_dag.filter(|dag_id| *dag_id != "~") {
                Some(dag_id) => dag_id.to_string(),
                None => {
                    return Err(ApiError::BadRequest(format!(
                        "When the URL dag_id is '~', every entry must provide a concrete dag_id (missing on dag_run_id: '{}').",
                        item.dag_run_id
                    )));
                }
            }
        } else {
            if let Some(entry_dag) = entry_dag
                && entry_dag != url_dag_id
            {
                return Err(ApiError::BadRequest(format!(
                    "Entry dag_id '{entry_dag}' does not match the URL dag_id '{url_dag_id}'."
                )));
            }
            url_dag_id.to_string()
        };
        if seen.insert((dag_id.clone(), item.dag_run_id.clone())) {
            entries.push((dag_id, item.dag_run_id.clone()));
        }
    }
    Ok(entries)
}

/// FastAPI's JSON body decode fails before dependencies (and `action_logging`) run, so these errors
/// are neither logged nor collected twice.
pub fn bulk_clear_body_parse_failed(err: &ApiError) -> bool {
    match err {
        ApiError::Unprocessable(Value::Array(errors)) => errors.iter().any(|error| {
            matches!(
                error.get("type").and_then(Value::as_str),
                Some("json_invalid" | "missing")
            )
        }),
        _ => false,
    }
}

/// `BulkDAGRunClearBody` is validated twice by FastAPI: once for the
/// `requires_access_dag_run_clear_bulk` dependency body and once for the endpoint body. The
/// collected `RequestValidationError` errors are therefore rounded twice.
fn duplicate_bulk_validation(err: ApiError) -> ApiError {
    if bulk_clear_body_parse_failed(&err) {
        return err;
    }
    match err {
        ApiError::Unprocessable(Value::Array(errors)) => {
            let mut doubled = errors.clone();
            doubled.extend(errors);
            ApiError::Unprocessable(Value::Array(doubled))
        }
        other => other,
    }
}

pub fn validate_bulk_clear(bytes: &[u8]) -> Result<(), ApiError> {
    parse_bulk_body(bytes)
        .map(|_| ())
        .map_err(duplicate_bulk_validation)
}

pub fn parse_bulk_clear(url_dag_id: &str, bytes: &[u8]) -> Result<BulkClear, ApiError> {
    let body = parse_bulk_body(bytes)?;
    let entries = resolve_bulk_entries(url_dag_id, &body)?;
    Ok(BulkClear {
        entries,
        note: body.note,
        dry_run: body.dry_run,
        only_failed: body.only_failed,
        only_new: body.only_new,
    })
}

/// The Dags `requires_access_dag_run_clear_bulk` authorizes.
pub fn bulk_clear_entities(url_dag_id: &str, bytes: &[u8]) -> Vec<String> {
    let Ok(Value::Object(body)) = serde_json::from_slice::<Value>(bytes) else {
        return Vec::new();
    };
    let mut entities = Vec::new();
    let dag_runs = body
        .get("dag_runs")
        .and_then(Value::as_array)
        .map(Vec::as_slice)
        .unwrap_or(&[]);
    for item in dag_runs {
        let entry_dag = item
            .get("dag_id")
            .and_then(Value::as_str)
            .filter(|dag_id| !dag_id.is_empty())
            .unwrap_or(url_dag_id);
        if entry_dag != "~" && !entry_dag.is_empty() {
            entities.push(entry_dag.to_string());
        }
    }
    if dag_runs.is_empty()
        && [
            "partition_key",
            "partition_date_start",
            "partition_date_end",
        ]
        .iter()
        .any(|key| body.get(*key).is_some_and(|value| !value.is_null()))
        && !url_dag_id.is_empty()
        && url_dag_id != "~"
    {
        entities.push(url_dag_id.to_string());
    }
    entities
}

// ---------------------------------------------------------------------------
// Serialized Dag helpers
// ---------------------------------------------------------------------------

pub(crate) struct DagTasks {
    dag: Value,
    tasks: HashMap<String, Value>,
    order: Vec<String>,
}

impl DagTasks {
    pub(crate) fn from_dag(dag: Value, client_defaults: Option<&Value>) -> Self {
        let mut tasks = HashMap::new();
        let mut order = Vec::new();
        if let Some(items) = dag.get("tasks").and_then(Value::as_array) {
            for item in items {
                let raw = item.get("__var").unwrap_or(item);
                let task = crate::tasks::effective_task(raw, client_defaults);
                if let Some(task_id) = task.get("task_id").and_then(Value::as_str) {
                    if !tasks.contains_key(task_id) {
                        order.push(task_id.to_string());
                    }
                    tasks.insert(task_id.to_string(), task);
                }
            }
        }
        Self { dag, tasks, order }
    }

    pub(crate) fn get(&self, task_id: &str) -> Option<&Value> {
        self.tasks.get(task_id)
    }

    fn partial(&self) -> bool {
        self.dag
            .get("partial")
            .and_then(Value::as_bool)
            .unwrap_or(false)
    }

    fn has_dynamic_nodes(&self) -> bool {
        self.tasks.values().any(needs_expansion)
            || self.dag.get("task_group").is_some_and(task_group_has_loop)
    }

    fn has_mapped(&self) -> bool {
        self.tasks.values().any(needs_expansion)
    }
}

/// True when the task carries a non-empty executor_config (encoded dict, plain dict or object).
pub(crate) fn task_has_executor_config(task: &Value) -> bool {
    match task.get("executor_config") {
        None | Some(Value::Null) => false,
        Some(Value::Object(map)) => {
            if map.get("__type").and_then(Value::as_str) == Some("dict") {
                return map
                    .get("__var")
                    .and_then(Value::as_object)
                    .is_some_and(|inner| !inner.is_empty());
            }
            if map.contains_key("__classname__") {
                return map
                    .get("__data__")
                    .and_then(Value::as_object)
                    .is_some_and(|inner| !inner.is_empty());
            }
            !map.is_empty()
        }
        Some(_) => true,
    }
}

fn task_group_has_loop(group: &Value) -> bool {
    if group.get("loop").is_some_and(|value| !value.is_null()) {
        return true;
    }
    group
        .get("children")
        .and_then(Value::as_object)
        .into_iter()
        .flat_map(|children| children.values())
        .any(|child| {
            child.get(0).and_then(Value::as_str) == Some("taskgroup")
                && child.get(1).is_some_and(task_group_has_loop)
        })
}

fn needs_expansion(task: &Value) -> bool {
    let flag = |key: &str| task.get(key).and_then(Value::as_bool) == Some(true);
    flag("_is_mapped") || flag("_needs_expansion")
}

fn task_string(task: &Value, key: &str, default: &str) -> String {
    task.get(key)
        .and_then(Value::as_str)
        .unwrap_or(default)
        .to_string()
}

fn task_display_name(task_id: &str, task: &Value) -> String {
    let legacy = task
        .get("task_display_name")
        .and_then(Value::as_str)
        .filter(|text| !text.is_empty());
    let current = task
        .get("_task_display_name")
        .and_then(Value::as_str)
        .filter(|text| !text.is_empty());
    legacy.or(current).unwrap_or(task_id).to_string()
}

fn task_operator_name(task: &Value) -> String {
    let custom = task
        .get("_operator_name")
        .and_then(Value::as_str)
        .filter(|text| !text.is_empty());
    custom
        .map(str::to_string)
        .unwrap_or_else(|| task_string(task, "task_type", ""))
}

pub(crate) fn task_retries(task: &Value) -> i32 {
    task.get("retries")
        .and_then(|value| {
            value
                .as_i64()
                .or_else(|| value.as_f64().map(|float| float as i64))
        })
        .unwrap_or(0) as i32
}

fn task_epoch(task: &Value, key: &str) -> Option<DateTime<Utc>> {
    let secs = task.get(key).and_then(Value::as_f64)?;
    chrono::DateTime::<Utc>::from_timestamp(secs.floor() as i64, 0)
}

fn compute_priority_weight(task: &Value, tasks: &DagTasks) -> i64 {
    let map: HashMap<&str, &Value> = tasks
        .tasks
        .iter()
        .map(|(id, value)| (id.as_str(), value))
        .collect();
    let rule = task_string(task, "weight_rule", "downstream");
    crate::dags_write::priority_weight(task, &map, &rule)
}

fn literal_mapped_count(task: &Value) -> Option<usize> {
    if !needs_expansion(task) {
        return None;
    }
    let attr = task
        .get("_expand_input_attr")
        .and_then(Value::as_str)
        .unwrap_or("op_kwargs_expand_input");
    let input = task
        .get(attr)
        .or_else(|| task.get("op_kwargs_expand_input"))
        .or_else(|| task.get("expand_input"))?;
    let kind = input.get("type")?.as_str()?;
    let value = input.get("value")?;
    match kind {
        "dict-of-lists" => {
            let map = encoded_dict(value)?;
            if map.is_empty() {
                return Some(0);
            }
            let mut count = 1_usize;
            for item in map.values() {
                let plain = plain_encoded(item)?;
                let Value::Array(items) = plain else {
                    return None;
                };
                count = count.checked_mul(items.len())?;
            }
            Some(count)
        }
        "list-of-dicts" => match plain_encoded(value)? {
            Value::Array(items) => Some(items.len()),
            _ => None,
        },
        _ => None,
    }
}

fn encoded_dict(value: &Value) -> Option<&Map<String, Value>> {
    if let Some(kind) = value.get("__type") {
        if kind.as_str() != Some("dict") {
            return None;
        }
        return value.get("__var").and_then(Value::as_object);
    }
    value.as_object()
}

fn plain_encoded(value: &Value) -> Option<Value> {
    match value {
        Value::Object(map) => {
            if let Some(kind) = map.get("__type") {
                match kind.as_str() {
                    Some("list" | "tuple" | "set") => Some(
                        map.get("__var")
                            .cloned()
                            .unwrap_or_else(|| Value::Array(Vec::new())),
                    ),
                    _ => None,
                }
            } else {
                Some(value.clone())
            }
        }
        other => Some(other.clone()),
    }
}

// ---------------------------------------------------------------------------
// Database helpers
// ---------------------------------------------------------------------------

#[derive(Debug, Clone)]
struct RunInfo {
    pk: i32,
    dag_id: String,
    run_id: String,
    logical_date: Option<DateTime<Utc>>,
    created_dag_version_id: Option<String>,
    bundle_version: Option<String>,
    run_type: String,
    state: Option<String>,
    conf: Value,
    context_carrier: Option<Value>,
}

#[derive(Debug, Clone)]
struct LatestDag {
    dag: Value,
    client_defaults: Option<Value>,
}

impl LatestDag {
    fn tasks(&self) -> DagTasks {
        DagTasks::from_dag(self.dag.clone(), self.client_defaults.as_ref())
    }

    fn missing(&self) -> bool {
        self.dag.is_null()
    }
}

async fn query_run(
    executor: &mut sqlx::PgConnection,
    dag_id: &str,
    run_id: &str,
    lock: bool,
) -> Result<Option<RunInfo>, sqlx::Error> {
    let sql = if lock {
        r#"
        select id, dag_id, run_id, logical_date, created_dag_version_id::text as version_id,
               bundle_version, run_type, state, conf, context_carrier
        from dag_run where dag_id = $1 and run_id = $2 for update
        "#
    } else {
        r#"
        select id, dag_id, run_id, logical_date, created_dag_version_id::text as version_id,
               bundle_version, run_type, state, conf, context_carrier
        from dag_run where dag_id = $1 and run_id = $2
        "#
    };
    let row = sqlx::query(sql)
        .bind(dag_id)
        .bind(run_id)
        .fetch_optional(&mut *executor)
        .await?;
    row.map(|row| -> Result<RunInfo, sqlx::Error> {
        Ok(RunInfo {
            pk: row.try_get("id")?,
            dag_id: row.try_get("dag_id")?,
            run_id: row.try_get("run_id")?,
            logical_date: row.try_get("logical_date")?,
            created_dag_version_id: row.try_get("version_id")?,
            bundle_version: row.try_get("bundle_version")?,
            run_type: row.try_get("run_type")?,
            state: row.try_get("state")?,
            conf: row
                .try_get::<Option<Value>, _>("conf")?
                .unwrap_or_else(|| json!({})),
            context_carrier: row.try_get("context_carrier")?,
        })
    })
    .transpose()
}

async fn latest_dag_version(
    executor: &mut sqlx::PgConnection,
    dag_id: &str,
) -> Result<Option<(String, Option<String>)>, sqlx::Error> {
    let row = sqlx::query(
        "select id::text as id, bundle_version from dag_version \
         where dag_id = $1 order by version_number desc limit 1",
    )
    .bind(dag_id)
    .fetch_optional(&mut *executor)
    .await?;
    row.map(|row| -> Result<(String, Option<String>), sqlx::Error> {
        Ok((row.try_get("id")?, row.try_get("bundle_version")?))
    })
    .transpose()
}

async fn latest_serialized(
    executor: &mut sqlx::PgConnection,
    dag_id: &str,
) -> Result<Option<LatestDag>, sqlx::Error> {
    let row = sqlx::query(
        r#"
        select s.data->'dag' as dag, s.data->'client_defaults' as client_defaults
        from dag_version v
        join serialized_dag s on s.dag_version_id = v.id
        where v.dag_id = $1
        order by v.version_number desc
        limit 1
        "#,
    )
    .bind(dag_id)
    .fetch_optional(&mut *executor)
    .await?;
    Ok(row.map(|row| LatestDag {
        dag: row
            .try_get::<Option<Value>, _>("dag")
            .ok()
            .flatten()
            .unwrap_or(Value::Null),
        client_defaults: row
            .try_get::<Option<Value>, _>("client_defaults")
            .ok()
            .flatten()
            .filter(|value| !value.is_null()),
    }))
}

async fn dag_for_version(
    executor: &mut sqlx::PgConnection,
    version_id: &str,
) -> Result<Option<LatestDag>, sqlx::Error> {
    let row = sqlx::query(
        "select data->'dag' as dag, data->'client_defaults' as client_defaults \
         from serialized_dag where dag_version_id = $1::uuid",
    )
    .bind(version_id)
    .fetch_optional(&mut *executor)
    .await?;
    Ok(row.map(|row| LatestDag {
        dag: row
            .try_get::<Option<Value>, _>("dag")
            .ok()
            .flatten()
            .unwrap_or(Value::Null),
        client_defaults: row
            .try_get::<Option<Value>, _>("client_defaults")
            .ok()
            .flatten()
            .filter(|value| !value.is_null()),
    }))
}

async fn resolved_run_version(
    executor: &mut sqlx::PgConnection,
    run: &RunInfo,
) -> Result<Option<String>, sqlx::Error> {
    if run.bundle_version.as_deref().is_none_or(str::is_empty)
        || run.created_dag_version_id.is_none()
    {
        return Ok(latest_dag_version(executor, &run.dag_id)
            .await?
            .map(|(id, _)| id));
    }
    Ok(run.created_dag_version_id.clone())
}

async fn run_dag(
    executor: &mut sqlx::PgConnection,
    run: &RunInfo,
) -> Result<Option<(String, LatestDag)>, sqlx::Error> {
    let Some(version) = resolved_run_version(&mut *executor, run).await? else {
        return Ok(None);
    };
    let dag = dag_for_version(&mut *executor, &version).await?;
    Ok(dag.map(|dag| (version, dag)))
}

fn missing_run(dag_id: &str, run_id: &str) -> ApiError {
    ApiError::NotFound(format!(
        "The DagRun with dag_id: `{dag_id}` and run_id: `{run_id}` was not found"
    ))
}

fn missing_run_dag(dag_id: &str) -> ApiError {
    ApiError::NotFound(format!("Dag with id {dag_id} was not found"))
}

fn missing_dag_data(dag_id: &str) -> ApiError {
    ApiError::Internal(format!("Serialized Dag data for '{dag_id}' is unavailable"))
}

async fn dag_data_missing(
    executor: &mut sqlx::PgConnection,
    dag_id: &str,
) -> Result<bool, sqlx::Error> {
    Ok(latest_serialized(&mut *executor, dag_id)
        .await?
        .is_some_and(|dag| dag.missing()))
}

async fn run_dag_data_missing(
    executor: &mut sqlx::PgConnection,
    dag_id: &str,
    run_id: &str,
) -> Result<bool, sqlx::Error> {
    let Some(run) = query_run(&mut *executor, dag_id, run_id, false).await? else {
        return Ok(false);
    };
    Ok(run_dag(&mut *executor, &run)
        .await?
        .is_some_and(|(_, dag)| dag.missing()))
}

async fn get_run_and_dag(
    executor: &mut sqlx::PgConnection,
    dag_id: &str,
    run_id: &str,
    lock: bool,
) -> Result<(RunInfo, String, LatestDag), ApiError> {
    let Some(run) = query_run(&mut *executor, dag_id, run_id, lock)
        .await
        .map_err(internal)?
    else {
        return Err(missing_run(dag_id, run_id));
    };
    let Some((version, dag)) = run_dag(&mut *executor, &run).await.map_err(internal)? else {
        return Err(missing_run_dag(dag_id));
    };
    if dag.missing() {
        return Err(missing_dag_data(dag_id));
    }
    Ok((run, version, dag))
}

async fn get_run_and_dag_pool(
    pool: &PgPool,
    dag_id: &str,
    run_id: &str,
) -> Result<(RunInfo, String, LatestDag), ApiError> {
    let mut conn = pool.acquire().await.map_err(internal)?;
    get_run_and_dag(&mut conn, dag_id, run_id, false).await
}

async fn latest_dag_required(
    executor: &mut sqlx::PgConnection,
    dag_id: &str,
) -> Result<LatestDag, ApiError> {
    let latest = latest_serialized(executor, dag_id)
        .await
        .map_err(internal)?
        .ok_or_else(|| ApiError::NotFound(format!("The Dag with ID: `{dag_id}` was not found")))?;
    if latest.missing() {
        return Err(missing_dag_data(dag_id));
    }
    Ok(latest)
}

// ---------------------------------------------------------------------------
// Task instance helpers
// ---------------------------------------------------------------------------

#[derive(Debug, Clone)]
struct TiRow {
    id: String,
    task_id: String,
    region_id: String,
    region_index: i32,
    state: Option<String>,
    try_number: i32,
    max_tries: i32,
    dag_version_id: Option<String>,
    executor_config_present: bool,
}

const TI_SELECT: &str = r#"
select id::text as id, task_id, region_id::text as region_id, region_index,
       state, try_number, max_tries, dag_version_id::text as dag_version_id,
       (executor_config is not null) as executor_config_present
from task_instance
"#;

fn ti_from_row(row: &sqlx::postgres::PgRow) -> Result<TiRow, sqlx::Error> {
    Ok(TiRow {
        id: row.try_get("id")?,
        task_id: row.try_get("task_id")?,
        region_id: row.try_get("region_id")?,
        region_index: row.try_get("region_index")?,
        state: row.try_get("state")?,
        try_number: row.try_get("try_number")?,
        max_tries: row.try_get("max_tries")?,
        dag_version_id: row.try_get("dag_version_id")?,
        executor_config_present: row.try_get("executor_config_present")?,
    })
}

async fn select_run_tis(
    executor: &mut sqlx::PgConnection,
    dag_id: &str,
    run_id: &str,
    only_failed: bool,
    task_ids: Option<&[String]>,
    lock: bool,
) -> Result<Vec<TiRow>, sqlx::Error> {
    // A clear that will write locks the rows, so the state it branches on cannot move under it.
    // The run is locked first.
    let lock = if lock { "for update" } else { "" };
    let sql = format!(
        "{TI_SELECT} where dag_id = $1 and run_id = $2 and working_set \
         and (not $3::bool or state in ('failed', 'upstream_failed')) \
         and ($4::text[] is null or task_id = any($4)) {lock}"
    );
    let ids = task_ids.map(|ids| ids.to_vec());
    let rows = sqlx::query(sqlx::AssertSqlSafe(sql))
        .bind(dag_id)
        .bind(run_id)
        .bind(only_failed)
        .bind(ids)
        .fetch_all(&mut *executor)
        .await?;
    rows.iter().map(ti_from_row).collect()
}

#[allow(clippy::too_many_arguments)]
async fn insert_ti(
    tx: &mut Transaction<'_, Postgres>,
    dag_id: &str,
    run_id: &str,
    task_id: &str,
    task: &Value,
    tasks: &DagTasks,
    version_id: Option<&str>,
    region_id: &str,
    region_index: i32,
    state: Option<&str>,
    display_name: Option<&str>,
    context_carrier: Option<&Value>,
    executor_config: Option<&[u8]>,
) -> Result<String, sqlx::Error> {
    let has_config = task_has_executor_config(task);
    if has_config && executor_config.is_none() {
        return Err(sqlx::Error::Protocol(
            "task executor_config requires the Python proxy".into(),
        ));
    }
    let executor_config = executor_config
        .map(ToOwned::to_owned)
        .unwrap_or_else(|| vec![0x80_u8, 0x05, 0x7d, 0x94, 0x2e]);
    let id = Uuid::now_v7().to_string();
    let unixname = std::env::var("USER").unwrap_or_else(|_| "airflow".to_string());
    let pool_slots = task
        .get("pool_slots")
        .and_then(Value::as_f64)
        .unwrap_or(1.0) as i32;
    let priority_weight = compute_priority_weight(task, tasks);
    let retries = task_retries(task);
    let is_stub = task
        .get("is_stub")
        .and_then(Value::as_bool)
        .unwrap_or(false);
    sqlx::query(
        r#"
        insert into task_instance (
            id, task_id, dag_id, run_id, try_number, hostname, unixname, queue, pool, pool_slots,
            priority_weight, max_tries, executor, executor_config, operator,
            custom_operator_name, is_stub, region_index, region_id, state, working_set,
            task_display_name, dag_version_id, context_carrier, updated_at
        ) values (
            $1::uuid, $2, $3, $4, 0, '', $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15,
            $16, $17::uuid, $18, true, $19, $20::uuid, $21, now()
        )
        "#,
    )
    .bind(&id)
    .bind(task_id)
    .bind(dag_id)
    .bind(run_id)
    .bind(&unixname)
    .bind(task_string(task, "queue", "default"))
    .bind(task_string(task, "pool", "default_pool"))
    .bind(pool_slots)
    .bind(priority_weight)
    .bind(retries)
    .bind(task.get("executor").and_then(Value::as_str))
    // Stored bytes for a same-version refresh; default is pickle protocol 5 of `{}`.
    .bind(executor_config)
    .bind(task_string(task, "task_type", ""))
    .bind(task_operator_name(task))
    .bind(is_stub)
    .bind(region_index)
    .bind(region_id)
    .bind(state)
    .bind(display_name)
    .bind(version_id)
    .bind(context_carrier.map(crate::task_carrier::encode_carrier))
    .execute(&mut **tx)
    .await?;
    Ok(id)
}

async fn ensure_original_region(
    tx: &mut Transaction<'_, Postgres>,
    dag_id: &str,
    run_id: &str,
    node_id: &str,
) -> Result<String, sqlx::Error> {
    crate::dags_write::ensure_original_region(tx, dag_id, run_id, node_id).await
}

pub(crate) async fn archive_ti(
    tx: &mut Transaction<'_, Postgres>,
    id: &str,
    reason: &str,
    now: DateTime<Utc>,
) -> Result<(), sqlx::Error> {
    let sql = if reason == "superseded" {
        r#"
        update task_instance
           set state = case
                 when state in ('success', 'failed', 'skipped', 'upstream_failed', 'removed') then state
                 when state is null or state in ('scheduled', 'queued', 'up_for_retry') then state
                 else 'failed' end,
               end_date = case
                 when state in ('success', 'failed', 'skipped', 'upstream_failed', 'removed') then end_date
                 when state is null or state in ('scheduled', 'queued', 'up_for_retry') then end_date
                 when end_date is null then $2
                 else end_date end,
               duration = case
                 when state in ('success', 'failed', 'skipped', 'upstream_failed', 'removed') then duration
                 when state is null or state in ('scheduled', 'queued', 'up_for_retry') then duration
                 when end_date is null and start_date is not null
                 then extract(epoch from ($2 - start_date))
                 when end_date is null then null
                 else duration end,
               working_set = null,
               archived_reason = $3,
               trigger_id = null,
               updated_at = $2
         where id = $1::uuid and working_set
        "#
    } else {
        r#"
        update task_instance
           set state = case
                 when state in ('success', 'failed', 'skipped', 'upstream_failed', 'removed') then state
                 else 'failed' end,
               end_date = case
                 when state in ('success', 'failed', 'skipped', 'upstream_failed', 'removed') then end_date
                 when end_date is null then $2
                 else end_date end,
               duration = case
                 when state in ('success', 'failed', 'skipped', 'upstream_failed', 'removed') then duration
                 when end_date is null and start_date is not null
                 then extract(epoch from ($2 - start_date))
                 when end_date is null then null
                 else duration end,
               working_set = null,
               archived_reason = $3,
               trigger_id = null,
               updated_at = $2
         where id = $1::uuid and working_set
        "#
    };
    sqlx::query(sqlx::AssertSqlSafe(sql))
        .bind(id)
        .bind(now)
        .bind(reason)
        .execute(&mut **tx)
        .await?;
    Ok(())
}

/// `prepare_db_for_next_try` + the subsequent clear refresh, writing the successor directly.
#[allow(clippy::too_many_arguments)]
pub(crate) async fn insert_successor(
    tx: &mut Transaction<'_, Postgres>,
    old_id: &str,
    now: DateTime<Utc>,
) -> Result<String, sqlx::Error> {
    let id = Uuid::now_v7().to_string();
    sqlx::query(
        r#"
        insert into task_instance (
            id, task_id, dag_id, run_id, region_index, region_id, start_date, end_date, duration,
            state, try_number, max_tries, working_set, archived_reason, hostname, unixname, pool,
            pool_slots, queue, priority_weight, operator, custom_operator_name, is_stub,
            queued_dttm, scheduled_dttm, queued_by_job_id, last_heartbeat_at, pid, executor,
            executor_config, updated_at, rendered_map_index, context_carrier,
            external_executor_id, trigger_id, trigger_timeout, next_method, next_kwargs,
            task_display_name, dag_version_id, retry_delay_override, retry_reason, retry_at
        )
        select $1::uuid, old.task_id, old.dag_id, old.run_id, old.region_index, old.region_id,
               null, null, null, null, old.try_number + 1, old.max_tries, true, null, null, null,
               old.pool, old.pool_slots, old.queue, old.priority_weight, old.operator,
               old.custom_operator_name, old.is_stub, null, null, null, null, null, old.executor,
               old.executor_config, $2, old.rendered_map_index, old.context_carrier, null, null,
               old.trigger_timeout, null, 'null'::jsonb, old.task_display_name, old.dag_version_id, null,
               null, null
        from task_instance old
        where old.id = $3::uuid
        "#,
    )
    .bind(&id)
    .bind(now)
    .bind(old_id)
    .execute(&mut **tx)
    .await?;
    sqlx::query(
        r#"
        insert into task_instance_note (ti_id, user_id, content, created_at, updated_at)
        select $1::uuid, user_id, content, created_at, updated_at
        from task_instance_note
        where ti_id = $2::uuid
        "#,
    )
    .bind(&id)
    .bind(old_id)
    .execute(&mut **tx)
    .await?;
    Ok(id)
}

#[allow(clippy::too_many_arguments)]
pub(crate) async fn refresh_ti_fields(
    tx: &mut Transaction<'_, Postgres>,
    id: &str,
    task: Option<&Value>,
    tasks: Option<&DagTasks>,
    task_id: &str,
    max_tries: i32,
    dag_version: Option<&str>,
    task_version: Option<&str>,
    now: DateTime<Utc>,
) -> Result<(), sqlx::Error> {
    if let Some(task) = task {
        let has_config = task_has_executor_config(task);
        if has_config {
            let row = sqlx::query(
                "select dag_version_id::text as dag_version_id, executor_config \
                 from task_instance where id = $1::uuid",
            )
            .bind(id)
            .fetch_one(&mut **tx)
            .await?;
            let old_version: Option<String> = row.try_get("dag_version_id")?;
            let old_config: Option<Vec<u8>> = row.try_get("executor_config")?;
            if old_version.as_deref() != task_version || old_config.is_none() {
                return Err(sqlx::Error::Protocol(
                    "task executor_config version change requires the Python proxy".into(),
                ));
            }
        }
        let priority_weight = match tasks {
            Some(tasks) => compute_priority_weight(task, tasks),
            None => compute_priority_weight(
                task,
                &DagTasks {
                    dag: Value::Null,
                    tasks: HashMap::from([(task_id.to_string(), task.clone())]),
                    order: vec![task_id.to_string()],
                },
            ),
        };
        let pool_slots = task
            .get("pool_slots")
            .and_then(Value::as_f64)
            .unwrap_or(1.0) as i32;
        let is_stub = task
            .get("is_stub")
            .and_then(Value::as_bool)
            .unwrap_or(false);
        sqlx::query(
            r#"
            update task_instance
               set max_tries = $2, queue = $3, pool = $4, pool_slots = $5,
                   priority_weight = $6, executor = $7,
                   executor_config = case when $14 then executor_config else $8 end,
                   operator = $9, custom_operator_name = $10, is_stub = $11,
                   dag_version_id = $12::uuid, updated_at = $13
             where id = $1::uuid
            "#,
        )
        .bind(id)
        .bind(max_tries)
        .bind(task_string(task, "queue", "default"))
        .bind(task_string(task, "pool", "default_pool"))
        .bind(pool_slots)
        .bind(priority_weight)
        .bind(task.get("executor").and_then(Value::as_str))
        .bind(vec![0x80_u8, 0x05, 0x7d, 0x94, 0x2e])
        .bind(task_string(task, "task_type", ""))
        .bind(task_operator_name(task))
        .bind(is_stub)
        .bind(dag_version)
        .bind(now)
        .bind(has_config)
        .execute(&mut **tx)
        .await?;
    } else {
        sqlx::query(
            r#"
            update task_instance
               set max_tries = $2, dag_version_id = $3::uuid, updated_at = $4
             where id = $1::uuid
            "#,
        )
        .bind(id)
        .bind(max_tries)
        .bind(dag_version)
        .bind(now)
        .execute(&mut **tx)
        .await?;
    }
    Ok(())
}

async fn touch_run(
    tx: &mut Transaction<'_, Postgres>,
    run: &mut RunInfo,
    now: DateTime<Utc>,
) -> Result<Option<Value>, sqlx::Error> {
    let carrier = crate::task_carrier::new_dagrun_trace_carrier(&run.conf);
    let encoded = crate::task_carrier::encode_carrier(&carrier);
    let was_finished = matches!(run.state.as_deref(), Some("success" | "failed"));
    sqlx::query(
        r#"
        update dag_run
           set clear_number = clear_number + 1,
               queued_at = $3,
               context_carrier = $4,
               state = case when $5 then 'queued' else state end,
               start_date = case when $5 then null else start_date end,
               end_date = case when $5 then null else end_date end,
               last_scheduling_decision = case when $5 then null else last_scheduling_decision end,
               updated_at = $3
         where dag_id = $1 and run_id = $2
        "#,
    )
    .bind(&run.dag_id)
    .bind(&run.run_id)
    .bind(now)
    .bind(&encoded)
    .bind(was_finished)
    .execute(&mut **tx)
    .await?;
    crate::deadlines::recalculate_queued_at_deadlines(
        tx,
        run.pk,
        &run.dag_id,
        now,
        run.logical_date,
        now,
    )
    .await?;
    if was_finished {
        run.state = Some("queued".to_string());
    }
    run.context_carrier = Some(encoded.clone());
    Ok(Some(encoded))
}

async fn pin_versionless_tis(
    tx: &mut Transaction<'_, Postgres>,
    run: &RunInfo,
    version_id: &str,
    now: DateTime<Utc>,
) -> Result<(), sqlx::Error> {
    sqlx::query(
        r#"
        update task_instance
           set dag_version_id = $3::uuid, updated_at = $4
         where dag_id = $1 and run_id = $2 and working_set and dag_version_id is null
           and (state is null or state = any($5::text[]))
        "#,
    )
    .bind(&run.dag_id)
    .bind(&run.run_id)
    .bind(version_id)
    .bind(now)
    .bind(UNFINISHED_TI_STATES.to_vec())
    .execute(&mut **tx)
    .await?;
    Ok(())
}

async fn set_working_carriers(
    tx: &mut Transaction<'_, Postgres>,
    ids: &[String],
    run_carrier: Option<&Value>,
    now: DateTime<Utc>,
) -> Result<(), sqlx::Error> {
    for id in ids {
        let carrier = crate::task_carrier::new_task_run_carrier(run_carrier);
        sqlx::query(
            "update task_instance set context_carrier = $2, updated_at = $3 where id = $1::uuid",
        )
        .bind(id)
        .bind(crate::task_carrier::encode_carrier(&carrier))
        .bind(now)
        .execute(&mut **tx)
        .await?;
    }
    Ok(())
}

// ---------------------------------------------------------------------------
// verify_integrity / mapped reconciliation
// ---------------------------------------------------------------------------

async fn ensure_top_level_region(
    tx: &mut Transaction<'_, Postgres>,
    dag_id: &str,
    run_id: &str,
    node_id: &str,
) -> Result<String, sqlx::Error> {
    ensure_original_region(tx, dag_id, run_id, node_id).await
}

/// `DagRun.reconcile_legacy_expansions` (`models/dagrun.py:1954-2041`): recreate the
/// placeholder of a pre-region mapped expansion that a whole-task clear replaced. Every caller
/// holds the `dag_run` row lock (creation, clear, restart acknowledgement).
pub async fn reconcile_legacy_expansions(
    tx: &mut Transaction<'_, Postgres>,
    dag_id: &str,
    run_id: &str,
    version_id: Option<&str>,
) -> Result<(), sqlx::Error> {
    let regions: Vec<(String, String)> = sqlx::query_as(
        r#"
        select r.id::text as id, r.node_id
        from dynamic_region r
        where r.dag_id = $1 and r.run_id = $2
          and r.parent_region_id is null and r.forked_from_region_id is null
          and not exists (
              select 1 from task_instance ti
              where ti.working_set and ti.dag_id = r.dag_id and ti.run_id = r.run_id
                and ti.region_id = r.id)
          and not exists (
              select 1 from task_instance ti
              where ti.working_set and ti.dag_id = r.dag_id and ti.run_id = r.run_id
                and ti.task_id = r.node_id
                and ti.region_id = '00000000-0000-0000-0000-000000000000'::uuid)
          and exists (
              select 1 from task_instance ti
              where ti.working_set is null and ti.dag_id = r.dag_id and ti.run_id = r.run_id
                and ti.task_id = r.node_id
                and ti.region_id = '00000000-0000-0000-0000-000000000000'::uuid
                and ti.archived_reason = 'superseded')
        "#,
    )
    .bind(dag_id)
    .bind(run_id)
    .fetch_all(&mut **tx)
    .await?
    .into_iter()
    .map(Ok)
    .collect::<Result<Vec<_>, sqlx::Error>>()?;
    if regions.is_empty() {
        return Ok(());
    }
    let version_id = match version_id {
        Some(id) => id.to_string(),
        None => {
            let Some(id) = query_run(tx, dag_id, run_id, false)
                .await?
                .and_then(|run| run.created_dag_version_id)
            else {
                return Ok(());
            };
            id
        }
    };
    let Some(dag) = dag_for_version(tx, &version_id).await? else {
        return Ok(());
    };
    let tasks = dag.tasks();
    let region_ids: Vec<String> = regions.iter().map(|(id, _)| id.clone()).collect();
    let node_ids: Vec<String> = regions.iter().map(|(_, node)| node.clone()).collect();
    let live: Vec<(String, String)> = sqlx::query_as(
        r#"
        select distinct region_id::text as region_id, task_id
        from task_instance
        where dag_id = $1 and run_id = $2 and working_set
          and (region_id = any($3::uuid[]) or (region_id = '00000000-0000-0000-0000-000000000000'::uuid and task_id = any($4)))
        "#,
    )
    .bind(dag_id)
    .bind(run_id)
    .bind(&region_ids)
    .bind(&node_ids)
    .fetch_all(&mut **tx)
    .await?;
    let occupied: HashSet<String> = live
        .iter()
        .filter(|(_, task_id)| node_ids.contains(task_id))
        .map(|(region_id, _)| region_id.clone())
        .collect();
    let archiving: HashSet<String> = live
        .iter()
        .filter(|(region_id, _)| region_id == SENTINEL)
        .map(|(_, task_id)| task_id.clone())
        .collect();
    for (region_id, node_id) in regions {
        if occupied.contains(&region_id) || archiving.contains(&node_id) {
            continue;
        }
        let Some(task) = tasks.get(&node_id) else {
            continue;
        };
        if !needs_expansion(task) {
            continue;
        }
        let stored_config: Option<Vec<u8>> = sqlx::query_scalar(
            r#"
            select executor_config from task_instance
             where dag_id = $1 and run_id = $2 and task_id = $3
               and region_id = '00000000-0000-0000-0000-000000000000'::uuid
               and working_set is null and archived_reason = 'superseded'
             order by updated_at desc nulls last, id desc limit 1
            "#,
        )
        .bind(dag_id)
        .bind(run_id)
        .bind(&node_id)
        .fetch_optional(&mut **tx)
        .await?
        .flatten();
        insert_ti(
            tx,
            dag_id,
            run_id,
            &node_id,
            task,
            &tasks,
            Some(&version_id),
            &region_id,
            -1,
            None,
            None,
            None,
            stored_config.as_deref(),
        )
        .await?;
    }
    Ok(())
}

/// The superseded branch of `TaskInstance.complete_restart` (`models/taskinstance.py:1819-1827`):
/// archive the attempt and recreate the replacement region's placeholder. The caller holds the
/// `dag_run` and attempt row locks.
pub async fn supersede_restarting_attempt(
    tx: &mut Transaction<'_, Postgres>,
    ti_id: &str,
    dag_id: &str,
    run_id: &str,
    now: DateTime<Utc>,
) -> Result<(), sqlx::Error> {
    archive_ti(tx, ti_id, "superseded", now).await?;
    reconcile_legacy_expansions(tx, dag_id, run_id, None).await
}

async fn verify_integrity(
    tx: &mut Transaction<'_, Postgres>,
    run: &mut RunInfo,
    dag: &DagTasks,
    version_id: &str,
    now: DateTime<Utc>,
) -> Result<(), sqlx::Error> {
    if dag.has_dynamic_nodes() {
        reconcile_legacy_expansions(tx, &run.dag_id, &run.run_id, Some(version_id)).await?;
    }
    let live: Vec<TiRow> = sqlx::query(sqlx::AssertSqlSafe(format!(
        "{TI_SELECT} where dag_id = $1 and run_id = $2 and working_set \
         order by task_id, region_id, region_index"
    )))
    .bind(&run.dag_id)
    .bind(&run.run_id)
    .fetch_all(&mut **tx)
    .await?
    .iter()
    .map(ti_from_row)
    .collect::<Result<_, _>>()?;
    let mut task_ids: HashSet<String> = HashSet::new();
    for ti in &live {
        task_ids.insert(ti.task_id.clone());
        let Some(task) = dag.get(&ti.task_id) else {
            if ti.state.as_deref() != Some("removed")
                && run.state.as_deref() != Some("running")
                && !dag.partial()
            {
                sqlx::query(
                    "update task_instance set state = 'removed', updated_at = $2 where id = $1::uuid",
                )
                .bind(&ti.id)
                .bind(now)
                .execute(&mut **tx)
                .await?;
            }
            continue;
        };
        if ti.state.as_deref() == Some("removed") {
            if ti.try_number > 0 {
                archive_ti(tx, &ti.id, "retry", now).await?;
                let successor = insert_successor(tx, &ti.id, now).await?;
                sqlx::query(
                    "update task_instance set state = null, dag_version_id = $2::uuid, updated_at = $3 where id = $1::uuid",
                )
                .bind(&successor)
                .bind(version_id)
                .bind(now)
                .execute(&mut **tx)
                .await?;
            } else {
                sqlx::query(
                    "update task_instance set state = null, dag_version_id = $2::uuid, updated_at = $3 where id = $1::uuid",
                )
                .bind(&ti.id)
                .bind(version_id)
                .bind(now)
                .execute(&mut **tx)
                .await?;
            }
            let _ = task;
        }
    }
    let missing: Vec<String> = dag
        .order
        .iter()
        .filter(|task_id| !task_ids.contains(*task_id))
        .filter(|task_id| {
            let task = dag.get(task_id.as_str()).expect("task id from order");
            if run.run_type == "backfill" {
                return true;
            }
            let start = task_epoch(task, "start_date");
            let end = task_epoch(task, "end_date");
            let start_ok = match (start, run.logical_date) {
                (Some(start), Some(logical)) => start <= logical,
                _ => true,
            };
            let end_ok = match (end, run.logical_date) {
                (Some(end), Some(logical)) => logical <= end,
                _ => true,
            };
            start_ok && end_ok
        })
        .cloned()
        .collect();
    for task_id in missing {
        let Some(task) = dag.get(&task_id) else {
            continue;
        };
        let display = task_display_name(&task_id, task);
        let carrier = crate::task_carrier::new_task_run_carrier(run.context_carrier.as_ref());
        if needs_expansion(task) {
            let region_id = ensure_top_level_region(tx, &run.dag_id, &run.run_id, &task_id).await?;
            let literal = literal_mapped_count(task);
            if let Some(count) = literal.filter(|count| *count > 0) {
                for index in 0..count {
                    insert_ti(
                        tx,
                        &run.dag_id,
                        &run.run_id,
                        &task_id,
                        task,
                        dag,
                        Some(version_id),
                        &region_id,
                        index as i32,
                        None,
                        Some(&display),
                        Some(&carrier),
                        None,
                    )
                    .await?;
                }
            } else {
                let state = if literal == Some(0)
                    && task
                        .get("upstream_task_ids")
                        .and_then(Value::as_array)
                        .is_none_or(Vec::is_empty)
                    && task.get("depends_on_past").and_then(Value::as_bool) != Some(true)
                    && task.get("wait_for_downstream").and_then(Value::as_bool) != Some(true)
                {
                    Some("skipped")
                } else {
                    None
                };
                insert_ti(
                    tx,
                    &run.dag_id,
                    &run.run_id,
                    &task_id,
                    task,
                    dag,
                    Some(version_id),
                    &region_id,
                    -1,
                    state,
                    Some(&display),
                    Some(&carrier),
                    None,
                )
                .await?;
            }
        } else {
            insert_ti(
                tx,
                &run.dag_id,
                &run.run_id,
                &task_id,
                task,
                dag,
                Some(version_id),
                SENTINEL,
                -1,
                None,
                Some(&display),
                Some(&carrier),
                None,
            )
            .await?;
        }
    }
    Ok(())
}

// ---------------------------------------------------------------------------
// Real clear engine
// ---------------------------------------------------------------------------

#[allow(clippy::too_many_arguments)]
async fn clear_selected_tis(
    tx: &mut Transaction<'_, Postgres>,
    run: &mut RunInfo,
    selected: &[TiRow],
    only_failed: bool,
    run_on_latest_version: bool,
    now: DateTime<Utc>,
) -> Result<(), sqlx::Error> {
    if selected.is_empty() {
        return Ok(());
    }
    let whole_tasks = !only_failed;
    let has_legacy = whole_tasks
        && selected
            .iter()
            .any(|ti| ti.region_id == SENTINEL && ti.region_index >= 0);
    if has_legacy {
        let mut nodes: Vec<String> = selected
            .iter()
            .filter(|ti| ti.region_id == SENTINEL && ti.region_index >= 0)
            .map(|ti| ti.task_id.clone())
            .collect::<HashSet<_>>()
            .into_iter()
            .collect();
        nodes.sort();
        for node in nodes {
            ensure_original_region(tx, &run.dag_id, &run.run_id, &node).await?;
        }
    }

    let use_latest_for_ti = run_on_latest_version || run.created_dag_version_id.is_none();
    let latest_dag = if use_latest_for_ti {
        latest_serialized(tx, &run.dag_id).await?
    } else {
        None
    };
    let latest_version_id = if use_latest_for_ti {
        latest_dag_version(tx, &run.dag_id).await?.map(|(id, _)| id)
    } else {
        None
    };
    let refresh_version: Option<String> = if use_latest_for_ti {
        latest_version_id.clone()
    } else {
        resolved_run_version(tx, run).await?
    };
    let refresh_dag: Option<DagTasks> = if use_latest_for_ti {
        latest_dag.as_ref().map(LatestDag::tasks)
    } else {
        match refresh_version.as_deref() {
            Some(version) => dag_for_version(tx, version).await?.map(|dag| dag.tasks()),
            None => None,
        }
    };

    let mut working_ids: Vec<String> = Vec::new();
    for ti in selected {
        let legacy = whole_tasks && ti.region_id == SENTINEL && ti.region_index >= 0;
        let state = ti.state.as_deref();
        if state.is_some_and(|state| matches!(state, "running" | "restarting")) {
            sqlx::query(
                "update task_instance set state = 'restarting', updated_at = $2 where id = $1::uuid and working_set",
            )
            .bind(&ti.id)
            .bind(now)
            .execute(&mut **tx)
            .await?;
            working_ids.push(ti.id.clone());
            continue;
        }
        if legacy {
            archive_ti(tx, &ti.id, "superseded", now).await?;
            continue;
        }
        let task = refresh_dag
            .as_ref()
            .and_then(|dag| dag.get(&ti.task_id))
            .cloned();
        let task_ref = task.as_ref();
        let retries = task_ref.map(task_retries).unwrap_or(0);
        let dag_version = if use_latest_for_ti {
            latest_version_id.clone().or(ti.dag_version_id.clone())
        } else if ti.dag_version_id.is_none() {
            run.created_dag_version_id.clone()
        } else {
            ti.dag_version_id.clone()
        };
        if state.is_none() || state == Some("up_for_retry") {
            let previous = (ti.try_number - 1).max(0);
            let max_tries = match task_ref {
                Some(_) => previous + retries,
                None => ti.max_tries.max(previous),
            };
            sqlx::query(
                r#"
                update task_instance
                   set state = null, max_tries = $2, external_executor_id = null,
                       retry_reason = null, retry_delay_override = null, retry_at = null,
                       next_method = null,
                       next_kwargs = case when next_kwargs is not null then 'null'::jsonb else next_kwargs end,
                       dag_version_id = $3::uuid, updated_at = $4
                 where id = $1::uuid
                "#,
            )
            .bind(&ti.id)
            .bind(max_tries)
            .bind(&dag_version)
            .bind(now)
            .execute(&mut **tx)
            .await?;
            if task_ref.is_some() {
                refresh_ti_fields(
                    tx,
                    &ti.id,
                    task_ref,
                    refresh_dag.as_ref(),
                    &ti.task_id,
                    max_tries,
                    dag_version.as_deref(),
                    refresh_version.as_deref(),
                    now,
                )
                .await?;
            }
            working_ids.push(ti.id.clone());
            continue;
        }
        let max_tries = match task_ref {
            Some(_) => ti.try_number + retries,
            None => ti.max_tries.max(ti.try_number),
        };
        archive_ti(tx, &ti.id, "retry", now).await?;
        let successor = insert_successor(tx, &ti.id, now).await?;
        refresh_ti_fields(
            tx,
            &successor,
            task_ref,
            refresh_dag.as_ref(),
            &ti.task_id,
            max_tries,
            dag_version.as_deref(),
            refresh_version.as_deref(),
            now,
        )
        .await?;
        working_ids.push(successor);
    }

    let run_carrier = touch_run(tx, run, now).await?;

    if (run_on_latest_version || run.created_dag_version_id.is_none())
        && let (Some(latest), Some((latest_version_id, _))) = (
            latest_serialized(tx, &run.dag_id).await?,
            latest_dag_version(tx, &run.dag_id).await?,
        )
    {
        let latest_tasks = latest.tasks();
        let disable_bundle = latest_tasks
            .dag
            .get("disable_bundle_versioning")
            .and_then(Value::as_bool)
            .unwrap_or(false);
        let dag_table_bundle_version: Option<String> =
            sqlx::query_scalar("select bundle_version from dag where dag_id = $1")
                .bind(&run.dag_id)
                .fetch_optional(&mut **tx)
                .await?
                .flatten();
        let bundle_version = if disable_bundle {
            None
        } else {
            dag_table_bundle_version
        };
        sqlx::query(
                "update dag_run set created_dag_version_id = $3::uuid, bundle_version = $4, updated_at = $5 \
                 where dag_id = $1 and run_id = $2",
            )
            .bind(&run.dag_id)
            .bind(&run.run_id)
            .bind(&latest_version_id)
            .bind(&bundle_version)
            .bind(now)
            .execute(&mut **tx)
            .await?;
        run.created_dag_version_id = Some(latest_version_id.clone());
        run.bundle_version = bundle_version;
        verify_integrity(tx, run, &latest_tasks, &latest_version_id, now).await?;
    }

    if let Some(version_id) = run.created_dag_version_id.clone() {
        pin_versionless_tis(tx, run, &version_id, now).await?;
    }
    set_working_carriers(tx, &working_ids, run_carrier.as_ref(), now).await?;
    if has_legacy {
        reconcile_legacy_expansions(
            tx,
            &run.dag_id,
            &run.run_id,
            run.created_dag_version_id.as_deref(),
        )
        .await?;
    }
    Ok(())
}

async fn resolve_run_on_latest_version(
    executor: &mut sqlx::PgConnection,
    dag_id: &str,
    explicit: Option<bool>,
) -> Result<bool, sqlx::Error> {
    if let Some(value) = explicit {
        return Ok(value);
    }
    if let Some(latest) = latest_serialized(&mut *executor, dag_id).await?
        && let Some(value) = latest
            .dag
            .get("rerun_with_latest_version")
            .and_then(Value::as_bool)
    {
        return Ok(value);
    }
    Ok(airflow_config::get("core", "rerun_with_latest_version")
        .and_then(|value| crate::api_error::as_bool(&Value::String(value)))
        .unwrap_or(false))
}

async fn apply_note(
    tx: &mut Transaction<'_, Postgres>,
    run_pk: i32,
    note: Option<&str>,
    user_id: Option<&str>,
) -> Result<(), ApiError> {
    if let Some(note) = note {
        crate::dag_run_patch::set_note(tx, run_pk, Some(note), user_id)
            .await
            .map_err(internal)?;
    }
    Ok(())
}

fn new_task_ids_between(current: Option<&DagTasks>, latest: &DagTasks) -> Vec<String> {
    let Some(current) = current else {
        return Vec::new();
    };
    let current_ids: HashSet<&str> = current.order.iter().map(String::as_str).collect();
    latest
        .order
        .iter()
        .filter(|task_id| !current_ids.contains(task_id.as_str()))
        .cloned()
        .collect()
}

async fn get_new_task_ids(
    executor: &mut sqlx::PgConnection,
    run: &RunInfo,
    latest: &LatestDag,
) -> Result<Vec<String>, sqlx::Error> {
    let Some(version_id) = run.created_dag_version_id.as_deref() else {
        return Ok(Vec::new());
    };
    let Some(current) = dag_for_version(&mut *executor, version_id).await? else {
        return Ok(Vec::new());
    };
    Ok(new_task_ids_between(
        Some(&current.tasks()),
        &latest.tasks(),
    ))
}

async fn clear_run_real_tx(
    tx: &mut Transaction<'_, Postgres>,
    dag_id: &str,
    run_id: &str,
    body: &ClearRunBody,
    user_id: Option<&str>,
) -> Result<String, ApiError> {
    let (mut run, _, _) = get_run_and_dag(tx, dag_id, run_id, true).await?;
    if dag_data_missing(tx, dag_id).await.map_err(internal)? {
        return Err(missing_dag_data(dag_id));
    }
    let run_on_latest = resolve_run_on_latest_version(tx, dag_id, body.run_on_latest_version)
        .await
        .map_err(internal)?;
    let now = Utc::now();
    if body.only_new {
        let Some(latest) = latest_serialized(tx, dag_id).await.map_err(internal)? else {
            return Err(ApiError::Internal(format!(
                "Latest DAG version for '{dag_id}' not found"
            )));
        };
        if latest.missing() {
            return Err(missing_dag_data(dag_id));
        }
        let new_ids = get_new_task_ids(tx, &run, &latest)
            .await
            .map_err(internal)?;
        if !new_ids.is_empty() {
            if let Some((version_id, bundle_version)) =
                latest_dag_version(tx, dag_id).await.map_err(internal)?
            {
                sqlx::query(
                    "update dag_run set created_dag_version_id = $3::uuid, bundle_version = $4, updated_at = $5 \
                     where dag_id = $1 and run_id = $2",
                )
                .bind(dag_id)
                .bind(run_id)
                .bind(&version_id)
                .bind(&bundle_version)
                .bind(now)
                .execute(&mut **tx)
                .await
                .map_err(internal)?;
                sqlx::query(
                    "update task_instance set dag_version_id = $3::uuid, updated_at = $4 \
                     where dag_id = $1 and run_id = $2 and working_set",
                )
                .bind(dag_id)
                .bind(run_id)
                .bind(&version_id)
                .bind(now)
                .execute(&mut **tx)
                .await
                .map_err(internal)?;
                run.created_dag_version_id = Some(version_id.clone());
                run.bundle_version = bundle_version;
                let latest_tasks = latest.tasks();
                verify_integrity(tx, &mut run, &latest_tasks, &version_id, now)
                    .await
                    .map_err(internal)?;
            }
            let selected =
                select_run_tis(tx, dag_id, run_id, body.only_failed, Some(&new_ids), true)
                    .await
                    .map_err(internal)?;
            clear_selected_tis(
                tx,
                &mut run,
                &selected,
                body.only_failed,
                run_on_latest,
                now,
            )
            .await
            .map_err(internal)?;
        }
    } else {
        let selected = select_run_tis(tx, dag_id, run_id, body.only_failed, None, true)
            .await
            .map_err(internal)?;
        clear_selected_tis(
            tx,
            &mut run,
            &selected,
            body.only_failed,
            run_on_latest,
            now,
        )
        .await
        .map_err(internal)?;
    }
    apply_note(tx, run.pk, body.note.as_deref(), user_id).await?;
    let run = crate::dag_runs::run_in_tx(tx, dag_id, run_id)
        .await
        .map_err(internal)?
        .ok_or_else(|| {
            ApiError::NotFound(format!(
                "The DagRun with dag_id: `{dag_id}` and run_id: `{run_id}` was not found"
            ))
        })?;
    Ok(run.to_json())
}

// ---------------------------------------------------------------------------
// Dry-run helpers
// ---------------------------------------------------------------------------

async fn dry_run_items(
    pool: &PgPool,
    dag_id: &str,
    run_id: &str,
    only_failed: bool,
    only_new: bool,
) -> Result<Vec<Value>, ApiError> {
    if only_new {
        let latest = {
            let mut conn = pool.acquire().await.map_err(internal)?;
            latest_dag_required(&mut conn, dag_id).await?
        };
        let tasks = latest.tasks();
        let existing: HashSet<String> = sqlx::query_scalar::<_, String>(
            "select distinct task_id from task_instance where dag_id = $1 and run_id = $2 and working_set",
        )
        .bind(dag_id)
        .bind(run_id)
        .fetch_all(pool)
        .await
        .map_err(internal)?
        .into_iter()
        .collect();
        let mut new_ids: Vec<String> = tasks
            .order
            .iter()
            .filter(|task_id| !existing.contains(*task_id))
            .cloned()
            .collect();
        new_ids.sort();
        return Ok(new_ids
            .into_iter()
            .map(|task_id| json!({ "task_id": task_id, "task_display_name": task_id }))
            .collect());
    }
    let sql = if only_failed {
        "select id::text as id from task_instance where dag_id = $1 and run_id = $2 and working_set \
         and state in ('failed', 'upstream_failed')"
    } else {
        "select id::text as id from task_instance where dag_id = $1 and run_id = $2 and working_set"
    };
    let ids: Vec<String> = sqlx::query_scalar(sql)
        .bind(dag_id)
        .bind(run_id)
        .fetch_all(pool)
        .await
        .map_err(internal)?;
    let instances = crate::task_instances::by_ids_ordered(pool, &ids)
        .await
        .map_err(internal)?;
    instances
        .into_iter()
        .map(|instance| serde_json::to_value(instance).map_err(internal))
        .collect()
}

async fn dry_run_collection(
    pool: &PgPool,
    dag_id: &str,
    run_id: &str,
    only_failed: bool,
    only_new: bool,
) -> Result<String, ApiError> {
    let items = dry_run_items(pool, dag_id, run_id, only_failed, only_new).await?;
    Ok(json!({
        "task_instances": items,
        "total_entries": items.len() as i64,
    })
    .to_string())
}

// ---------------------------------------------------------------------------
// Public endpoints
// ---------------------------------------------------------------------------

pub async fn clear_run(
    dag_id: &str,
    run_id: &str,
    bytes: &[u8],
    user_id: Option<&str>,
) -> Result<String, ApiError> {
    let body = parse_clear_run(bytes)?;
    let pool = pool().await?;
    if body.dry_run {
        let (_, _, _) = get_run_and_dag_pool(pool, dag_id, run_id).await?;
        return dry_run_collection(pool, dag_id, run_id, body.only_failed, body.only_new).await;
    }
    let mut tx = pool.begin().await.map_err(internal)?;
    let result = clear_run_real_tx(&mut tx, dag_id, run_id, &body, user_id).await;
    match result {
        Ok(body) => {
            tx.commit().await.map_err(internal)?;
            Ok(body)
        }
        Err(error) => {
            let _ = tx.rollback().await;
            Err(error)
        }
    }
}

async fn bulk_runs_to_clear(
    executor: &mut sqlx::PgConnection,
    url_dag_id: &str,
    body: &BulkBody,
) -> Result<Vec<(String, String)>, ApiError> {
    if body.dag_runs.is_empty() {
        if url_dag_id == "~" {
            return Err(ApiError::BadRequest(
                "Partition selectors require a concrete dag_id; '~' is not supported.".to_string(),
            ));
        }
        let Some(latest) = latest_serialized(&mut *executor, url_dag_id)
            .await
            .map_err(internal)?
        else {
            return Err(ApiError::NotFound(format!(
                "The Dag with ID: `{url_dag_id}` was not found"
            )));
        };
        let run_ids: Vec<String> = if let Some(key) = &body.partition_key {
            sqlx::query_scalar(
                "select run_id from dag_run where dag_id = $1 and partition_key = $2 \
                 order by partition_date, run_id",
            )
            .bind(url_dag_id)
            .bind(key)
            .fetch_all(&mut *executor)
            .await
            .map_err(internal)?
        } else {
            let timetable = latest
                .dag
                .get("timetable")
                .and_then(|value| airflow_timetable::from_serialized(value).ok())
                .ok_or_else(|| {
                    ApiError::NotPorted(
                        "the partition date window needs the native timetable".to_string(),
                    )
                })?;
            let start = body
                .partition_date_start
                .map(|value| value.localize(&timetable));
            let end = body
                .partition_date_end
                .map(|value| value.localize(&timetable));
            sqlx::query_scalar(
                "select run_id from dag_run where dag_id = $1 and partition_date is not null \
                   and ($2::timestamptz is null or partition_date >= $2) \
                   and ($3::timestamptz is null or partition_date <= $3) \
                 order by partition_date, run_id",
            )
            .bind(url_dag_id)
            .bind(start)
            .bind(end)
            .fetch_all(&mut *executor)
            .await
            .map_err(internal)?
        };
        return Ok(run_ids
            .into_iter()
            .map(|run_id| (url_dag_id.to_string(), run_id))
            .collect());
    }
    resolve_bulk_entries(url_dag_id, body)
}

pub async fn bulk_clear(
    url_dag_id: &str,
    bytes: &[u8],
    user_id: Option<&str>,
) -> Result<String, ApiError> {
    let body = parse_bulk_body(bytes).map_err(duplicate_bulk_validation)?;
    let pool = pool().await?;
    if body.dry_run {
        let mut conn = pool.acquire().await.map_err(internal)?;
        let runs = bulk_runs_to_clear(&mut conn, url_dag_id, &body).await?;
        drop(conn);
        let mut items = Vec::new();
        for (dag_id, run_id) in runs {
            let _ = get_run_and_dag_pool(pool, &dag_id, &run_id).await?;
            items.extend(
                dry_run_items(pool, &dag_id, &run_id, body.only_failed, body.only_new).await?,
            );
        }
        return Ok(json!({
            "task_instances": items,
            "total_entries": items.len() as i64,
        })
        .to_string());
    }
    let mut tx = pool.begin().await.map_err(internal)?;
    let result: Result<String, ApiError> = async {
        let runs = bulk_runs_to_clear(&mut tx, url_dag_id, &body).await?;
        let clear_body = ClearRunBody {
            dry_run: false,
            only_failed: body.only_failed,
            only_new: body.only_new,
            run_on_latest_version: body.run_on_latest_version,
            note: body.note.clone(),
        };
        for (dag_id, run_id) in &runs {
            clear_run_real_tx(&mut tx, dag_id, run_id, &clear_body, user_id).await?;
        }
        let mut dag_runs = Vec::with_capacity(runs.len());
        for (dag_id, run_id) in &runs {
            let run = crate::dag_runs::run_in_tx(&mut tx, dag_id, run_id)
                .await
                .map_err(internal)?
                .ok_or_else(|| {
                    ApiError::NotFound(format!(
                        "The DagRun with dag_id: `{dag_id}` and run_id: `{run_id}` was not found"
                    ))
                })?;
            dag_runs.push(run);
        }
        Ok(crate::dag_runs::DagRunCollection {
            dag_runs,
            total_entries: runs.len() as i64,
            total_entries_limit: None,
            next_cursor: None,
            previous_cursor: None,
        }
        .to_json())
    }
    .await;
    match result {
        Ok(body) => {
            tx.commit().await.map_err(internal)?;
            Ok(body)
        }
        Err(error) => {
            let _ = tx.rollback().await;
            Err(error)
        }
    }
}

async fn select_partition_runs(
    executor: &mut sqlx::PgConnection,
    dag_id: &str,
    body: &ClearPartitionsBody,
) -> Result<Vec<(String, Option<String>, Option<DateTime<Utc>>)>, ApiError> {
    let latest = latest_dag_required(&mut *executor, dag_id).await?;
    if let Some(run_id) = &body.run_id {
        return sqlx::query_as(
            "select run_id, partition_key, partition_date from dag_run \
             where dag_id = $1 and run_id = $2 order by partition_date, run_id",
        )
        .bind(dag_id)
        .bind(run_id)
        .fetch_all(&mut *executor)
        .await
        .map_err(internal);
    }
    if let Some(key) = &body.partition_key {
        return sqlx::query_as(
            "select run_id, partition_key, partition_date from dag_run \
             where dag_id = $1 and partition_key = $2 order by partition_date, run_id",
        )
        .bind(dag_id)
        .bind(key)
        .fetch_all(&mut *executor)
        .await
        .map_err(internal);
    }
    let Some(timetable) = latest
        .dag
        .get("timetable")
        .and_then(|value| airflow_timetable::from_serialized(value).ok())
    else {
        return Err(ApiError::NotPorted(
            "the partition date window needs the native timetable".to_string(),
        ));
    };
    let start = body
        .partition_date_start
        .map(|value| value.localize(&timetable));
    let end = body
        .partition_date_end
        .map(|value| value.localize(&timetable));
    sqlx::query_as(
        "select run_id, partition_key, partition_date from dag_run \
         where dag_id = $1 and (partition_key is not null or partition_date is not null) \
           and ($2::timestamptz is null or partition_date >= $2) \
           and ($3::timestamptz is null or partition_date <= $3) \
         order by partition_date, run_id",
    )
    .bind(dag_id)
    .bind(start)
    .bind(end)
    .fetch_all(&mut *executor)
    .await
    .map_err(internal)
}

pub async fn clear_partitions(dag_id: &str, bytes: &[u8]) -> Result<String, ApiError> {
    let body = parse_clear_partitions(bytes)?;
    let pool = pool().await?;
    let mut tx = pool.begin().await.map_err(internal)?;
    let result: Result<String, ApiError> = async {
        let runs = select_partition_runs(&mut tx, dag_id, &body).await?;
    let mut dag_runs_cleared: i64 = 0;
        let mut clear_run_ids: Vec<String> = Vec::new();
        let now = Utc::now();
        for (run_id, partition_key, partition_date) in &runs {
            let already_cleared = partition_key.is_none() && partition_date.is_none();
            if already_cleared && !body.clear_task_instances {
                continue;
            }
            if !already_cleared {
                if !body.dry_run {
                    sqlx::query(
                        "update dag_run set partition_key = null, partition_date = null, updated_at = $3 \
                         where dag_id = $1 and run_id = $2",
                    )
                    .bind(dag_id)
                    .bind(run_id)
                    .bind(now)
                    .execute(&mut *tx)
                    .await
                    .map_err(internal)?;
                }
                dag_runs_cleared += 1;
            }
            if body.clear_task_instances {
                clear_run_ids.push(run_id.clone());
            }
        }
        let mut task_instances_cleared: i64 = 0;
        if body.clear_task_instances {
            if body.dry_run {
                if !clear_run_ids.is_empty() {
                    task_instances_cleared = sqlx::query_scalar(
                        "select count(*) from task_instance \
                         where dag_id = $1 and run_id = any($2) and working_set",
                    )
                    .bind(dag_id)
                    .bind(&clear_run_ids)
                    .fetch_one(&mut *tx)
                    .await
                    .map_err(internal)?;
                }
            } else {
                for run_id in &clear_run_ids {
                    let Some(mut run) = query_run(&mut tx, dag_id, run_id, true)
                        .await
                        .map_err(internal)?
                    else {
                        continue;
                    };
                    let selected =
                        select_run_tis(&mut tx, dag_id, run_id, false, None, true)
                            .await
                            .map_err(internal)?;
                    task_instances_cleared += selected.len() as i64;
                    if selected.is_empty() {
                        continue;
                    }
                    if run_dag_data_missing(&mut tx, dag_id, run_id)
                        .await
                        .map_err(internal)?
                    {
                        return Err(missing_dag_data(dag_id));
                    }
                    clear_selected_tis(&mut tx, &mut run, &selected, false, false, now)
                        .await
                        .map_err(internal)?;
                }
            }
        }
        Ok(json!({
            "dag_runs_cleared": dag_runs_cleared,
            "task_instances_cleared": task_instances_cleared,
            "dry_run": body.dry_run,
        })
        .to_string())
    }
    .await;
    match result {
        Ok(body) => {
            tx.commit().await.map_err(internal)?;
            Ok(body)
        }
        Err(error) => {
            let _ = tx.rollback().await;
            Err(error)
        }
    }
}

// ---------------------------------------------------------------------------
// Narrow proxy shapes (loop-aware clear, custom timetables, mapped/executor shapes)
// ---------------------------------------------------------------------------

async fn dag_has_loop(
    executor: &mut sqlx::PgConnection,
    dag_id: &str,
) -> Result<bool, sqlx::Error> {
    let Some(latest) = latest_serialized(&mut *executor, dag_id).await? else {
        return Ok(false);
    };
    Ok(latest
        .dag
        .get("task_group")
        .is_some_and(task_group_has_loop))
}

async fn run_version_has_loop(
    executor: &mut sqlx::PgConnection,
    dag_id: &str,
    run_id: &str,
) -> Result<bool, sqlx::Error> {
    let Some(run) = query_run(&mut *executor, dag_id, run_id, false).await? else {
        return Ok(false);
    };
    let Some((_, dag)) = run_dag(&mut *executor, &run).await? else {
        return Ok(false);
    };
    Ok(dag.dag.get("task_group").is_some_and(task_group_has_loop))
}

async fn run_has_gate_ti(
    executor: &mut sqlx::PgConnection,
    dag_id: &str,
    run_id: Option<&str>,
) -> Result<bool, sqlx::Error> {
    let exists: bool = if let Some(run_id) = run_id {
        sqlx::query_scalar(
            "select exists(select 1 from task_instance where dag_id = $1 and run_id = $2 \
             and working_set and operator = 'LoopGateOperator')",
        )
        .bind(dag_id)
        .bind(run_id)
        .fetch_one(&mut *executor)
        .await?
    } else {
        sqlx::query_scalar(
            "select exists(select 1 from task_instance where dag_id = $1 \
             and working_set and operator = 'LoopGateOperator')",
        )
        .bind(dag_id)
        .fetch_one(&mut *executor)
        .await?
    };
    Ok(exists)
}

/// A loop in the latest or the run's Dag, or a loop gate row in the run.
pub(crate) async fn run_has_loop(dag_id: &str, run_id: &str) -> Result<bool, ApiError> {
    let mut conn = pool().await?.acquire().await.map_err(internal)?;
    Ok(dag_has_loop(&mut conn, dag_id).await.map_err(internal)?
        || run_version_has_loop(&mut conn, dag_id, run_id)
            .await
            .map_err(internal)?
        || run_has_gate_ti(&mut conn, dag_id, Some(run_id))
            .await
            .map_err(internal)?)
}

async fn latest_timetable_supported(
    executor: &mut sqlx::PgConnection,
    dag_id: &str,
) -> Result<Option<bool>, sqlx::Error> {
    let Some(latest) = latest_serialized(&mut *executor, dag_id).await? else {
        return Ok(None);
    };
    if latest.missing() {
        return Ok(Some(false));
    }
    let supported = latest
        .dag
        .get("timetable")
        .is_some_and(|value| airflow_timetable::from_serialized(value).is_ok());
    Ok(Some(supported))
}

fn task_runs_for_date(task: &Value, run: &RunInfo) -> bool {
    if run.run_type == "backfill" {
        return true;
    }
    let start = task_epoch(task, "start_date");
    let end = task_epoch(task, "end_date");
    let start_ok = match (start, run.logical_date) {
        (Some(start), Some(logical)) => start <= logical,
        _ => true,
    };
    let end_ok = match (end, run.logical_date) {
        (Some(end), Some(logical)) => logical <= end,
        _ => true,
    };
    start_ok && end_ok
}

async fn missing_tasks_need_config_proxy(
    executor: &mut sqlx::PgConnection,
    run: &RunInfo,
    dag: &DagTasks,
) -> Result<bool, sqlx::Error> {
    let live: HashSet<String> = sqlx::query_scalar(
        "select distinct task_id from task_instance \
         where dag_id = $1 and run_id = $2 and working_set",
    )
    .bind(&run.dag_id)
    .bind(&run.run_id)
    .fetch_all(&mut *executor)
    .await?
    .into_iter()
    .collect();
    Ok(dag.order.iter().any(|task_id| {
        !live.contains(task_id)
            && dag
                .get(task_id)
                .is_some_and(|task| task_runs_for_date(task, run) && task_has_executor_config(task))
    }))
}

fn selected_refresh_config_needs_proxy(
    selected: &[TiRow],
    definition: Option<&DagTasks>,
    definition_version: Option<&str>,
) -> bool {
    selected.iter().any(|ti| {
        if matches!(ti.state.as_deref(), Some("running" | "restarting")) {
            return false;
        }
        let Some(task) = definition.and_then(|dag| dag.get(&ti.task_id)) else {
            return false;
        };
        task_has_executor_config(task)
            && (ti.dag_version_id.as_deref() != definition_version || !ti.executor_config_present)
    })
}

async fn current_or_latest_has_mapped(
    executor: &mut sqlx::PgConnection,
    run: &RunInfo,
    latest: Option<&LatestDag>,
    definition: Option<&DagTasks>,
) -> Result<bool, sqlx::Error> {
    if definition.is_some_and(DagTasks::has_mapped)
        || latest.is_some_and(|latest| latest.tasks().has_mapped())
    {
        return Ok(true);
    }
    if let Some(created) = run.created_dag_version_id.as_deref()
        && dag_for_version(&mut *executor, created)
            .await?
            .is_some_and(|dag| dag.tasks().has_mapped())
    {
        return Ok(true);
    }
    Ok(false)
}

async fn run_clear_needs_proxy_shapes(
    executor: &mut sqlx::PgConnection,
    dag_id: &str,
    run_id: &str,
    run_on_latest: bool,
    only_failed: bool,
    only_new: bool,
) -> Result<bool, sqlx::Error> {
    let Some(run) = query_run(&mut *executor, dag_id, run_id, false).await? else {
        return Ok(false);
    };
    let latest = latest_serialized(&mut *executor, dag_id).await?;
    if latest.as_ref().is_some_and(LatestDag::missing) {
        return Ok(true);
    }
    if let Some(version) = resolved_run_version(&mut *executor, &run).await?
        && dag_for_version(&mut *executor, &version)
            .await?
            .is_some_and(|dag| dag.missing())
    {
        return Ok(true);
    }
    let latest_version = latest_dag_version(&mut *executor, dag_id)
        .await?
        .map(|(id, _)| id);
    if only_new {
        let Some(latest_dag) = latest.as_ref() else {
            return Ok(false);
        };
        let new_ids = get_new_task_ids(&mut *executor, &run, latest_dag).await?;
        if new_ids.is_empty() {
            return Ok(false);
        }
        let Some(version_id) = latest_version else {
            return Ok(false);
        };
        let definition = latest_dag.tasks();
        if run.created_dag_version_id.as_deref() != Some(version_id.as_str())
            && current_or_latest_has_mapped(
                &mut *executor,
                &run,
                Some(latest_dag),
                Some(&definition),
            )
            .await?
        {
            return Ok(true);
        }
        if missing_tasks_need_config_proxy(&mut *executor, &run, &definition).await? {
            return Ok(true);
        }
        let selected = select_run_tis(
            &mut *executor,
            dag_id,
            run_id,
            only_failed,
            Some(&new_ids),
            false,
        )
        .await?;
        return Ok(selected_refresh_config_needs_proxy(
            &selected,
            Some(&definition),
            Some(&version_id),
        ));
    }
    let selected = select_run_tis(&mut *executor, dag_id, run_id, only_failed, None, false).await?;
    if selected.is_empty() {
        return Ok(false);
    }
    let use_latest = run_on_latest || run.created_dag_version_id.is_none();
    let (definition_version, definition_dag, update_verify) = if use_latest {
        (
            latest_version.clone(),
            latest.as_ref().map(LatestDag::tasks),
            latest.is_some() && latest_version.is_some(),
        )
    } else {
        let version = resolved_run_version(&mut *executor, &run).await?;
        let dag = match version.as_deref() {
            Some(version) => dag_for_version(&mut *executor, version)
                .await?
                .map(|dag| dag.tasks()),
            None => None,
        };
        (version, dag, false)
    };
    if definition_version != run.created_dag_version_id
        && current_or_latest_has_mapped(
            &mut *executor,
            &run,
            latest.as_ref(),
            definition_dag.as_ref(),
        )
        .await?
    {
        return Ok(true);
    }
    if update_verify
        && let Some(latest_dag) = latest.as_ref()
        && missing_tasks_need_config_proxy(&mut *executor, &run, &latest_dag.tasks()).await?
    {
        return Ok(true);
    }
    Ok(selected_refresh_config_needs_proxy(
        &selected,
        definition_dag.as_ref(),
        definition_version.as_deref(),
    ))
}

pub async fn clear_run_needs_proxy(
    dag_id: &str,
    run_id: &str,
    bytes: &[u8],
) -> Result<bool, ApiError> {
    let Ok(body) = parse_clear_run(bytes) else {
        return Ok(false);
    };
    let mut conn = pool().await?.acquire().await.map_err(internal)?;
    if dag_data_missing(&mut conn, dag_id)
        .await
        .map_err(internal)?
        || run_dag_data_missing(&mut conn, dag_id, run_id)
            .await
            .map_err(internal)?
    {
        return Ok(true);
    }
    if dag_has_loop(&mut conn, dag_id).await.map_err(internal)?
        || run_version_has_loop(&mut conn, dag_id, run_id)
            .await
            .map_err(internal)?
        || run_has_gate_ti(&mut conn, dag_id, Some(run_id))
            .await
            .map_err(internal)?
    {
        return Ok(true);
    }
    if body.dry_run {
        return Ok(false);
    }
    let run_on_latest =
        resolve_run_on_latest_version(&mut conn, dag_id, body.run_on_latest_version)
            .await
            .map_err(internal)?;
    run_clear_needs_proxy_shapes(
        &mut conn,
        dag_id,
        run_id,
        run_on_latest,
        body.only_failed,
        body.only_new,
    )
    .await
    .map_err(internal)
}

pub async fn bulk_clear_needs_proxy(url_dag_id: &str, bytes: &[u8]) -> Result<bool, ApiError> {
    let Ok(body) = parse_bulk_body(bytes) else {
        return Ok(false);
    };
    let mut conn = pool().await?.acquire().await.map_err(internal)?;
    if body.dag_runs.is_empty() {
        if url_dag_id == "~" {
            return Ok(false);
        }
        if dag_data_missing(&mut conn, url_dag_id)
            .await
            .map_err(internal)?
        {
            return Ok(true);
        }
        if dag_has_loop(&mut conn, url_dag_id)
            .await
            .map_err(internal)?
            || run_has_gate_ti(&mut conn, url_dag_id, None)
                .await
                .map_err(internal)?
        {
            return Ok(true);
        }
        if body.partition_key.is_none()
            && (body.partition_date_start.is_some() || body.partition_date_end.is_some())
            && latest_timetable_supported(&mut conn, url_dag_id)
                .await
                .map_err(internal)?
                == Some(false)
        {
            return Ok(true);
        }
        if body.dry_run {
            return Ok(false);
        }
        let runs = match bulk_runs_to_clear(&mut conn, url_dag_id, &body).await {
            Ok(runs) => runs,
            Err(ApiError::Internal(message)) => return Err(ApiError::Internal(message)),
            Err(_) => return Ok(false),
        };
        for (dag_id, run_id) in runs {
            let run_on_latest =
                resolve_run_on_latest_version(&mut conn, &dag_id, body.run_on_latest_version)
                    .await
                    .map_err(internal)?;
            if run_clear_needs_proxy_shapes(
                &mut conn,
                &dag_id,
                &run_id,
                run_on_latest,
                body.only_failed,
                body.only_new,
            )
            .await
            .map_err(internal)?
            {
                return Ok(true);
            }
        }
        return Ok(false);
    }
    let Ok(entries) = resolve_bulk_entries(url_dag_id, &body) else {
        return Ok(false);
    };
    for (dag_id, run_id) in entries {
        if dag_data_missing(&mut conn, &dag_id)
            .await
            .map_err(internal)?
            || run_dag_data_missing(&mut conn, &dag_id, &run_id)
                .await
                .map_err(internal)?
        {
            return Ok(true);
        }
        if dag_has_loop(&mut conn, &dag_id).await.map_err(internal)?
            || run_version_has_loop(&mut conn, &dag_id, &run_id)
                .await
                .map_err(internal)?
            || run_has_gate_ti(&mut conn, &dag_id, Some(&run_id))
                .await
                .map_err(internal)?
        {
            return Ok(true);
        }
        if body.dry_run {
            continue;
        }
        let run_on_latest =
            resolve_run_on_latest_version(&mut conn, &dag_id, body.run_on_latest_version)
                .await
                .map_err(internal)?;
        if run_clear_needs_proxy_shapes(
            &mut conn,
            &dag_id,
            &run_id,
            run_on_latest,
            body.only_failed,
            body.only_new,
        )
        .await
        .map_err(internal)?
        {
            return Ok(true);
        }
    }
    Ok(false)
}

pub async fn clear_partitions_needs_proxy(dag_id: &str, bytes: &[u8]) -> Result<bool, ApiError> {
    let Ok(body) = parse_clear_partitions(bytes) else {
        return Ok(false);
    };
    let mut conn = pool().await?.acquire().await.map_err(internal)?;
    if dag_data_missing(&mut conn, dag_id)
        .await
        .map_err(internal)?
        || match body.run_id.as_deref() {
            Some(run_id) => run_dag_data_missing(&mut conn, dag_id, run_id)
                .await
                .map_err(internal)?,
            None => false,
        }
    {
        return Ok(true);
    }
    if body.run_id.is_none()
        && body.partition_key.is_none()
        && (body.partition_date_start.is_some() || body.partition_date_end.is_some())
        && latest_timetable_supported(&mut conn, dag_id)
            .await
            .map_err(internal)?
            == Some(false)
    {
        return Ok(true);
    }
    if !body.clear_task_instances || body.dry_run {
        return Ok(false);
    }
    if dag_has_loop(&mut conn, dag_id).await.map_err(internal)?
        || run_has_gate_ti(&mut conn, dag_id, None)
            .await
            .map_err(internal)?
    {
        return Ok(true);
    }
    let runs = match select_partition_runs(&mut conn, dag_id, &body).await {
        Ok(runs) => runs,
        Err(ApiError::Internal(message)) => return Err(ApiError::Internal(message)),
        Err(_) => return Ok(false),
    };
    for (run_id, _, _) in runs {
        if run_version_has_loop(&mut conn, dag_id, &run_id)
            .await
            .map_err(internal)?
            || run_has_gate_ti(&mut conn, dag_id, Some(&run_id))
                .await
                .map_err(internal)?
            || run_clear_needs_proxy_shapes(&mut conn, dag_id, &run_id, false, false, false)
                .await
                .map_err(internal)?
        {
            return Ok(true);
        }
    }
    Ok(false)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_null_serialized_dag_is_missing() {
        assert!(
            LatestDag {
                dag: Value::Null,
                client_defaults: None
            }
            .missing()
        );
        assert!(
            !LatestDag {
                dag: json!({}),
                client_defaults: None
            }
            .missing()
        );
    }

    #[test]
    fn clear_run_body_validation_matches_the_model() {
        let valid = parse_clear_run(br#"{"dry_run":"yes","note":null}"#).expect("valid");
        assert!(valid.dry_run);
        assert!(!valid.only_failed);
        assert!(!valid.only_new);

        let both = parse_clear_run(br#"{"only_new":true,"only_failed":true}"#)
            .expect_err("mutually exclusive");
        assert!(
            both.body()
                .contains("only_new and only_failed are mutually exclusive")
        );

        let null_bool = parse_clear_run(br#"{"dry_run":null}"#).expect_err("bool type");
        assert!(null_bool.body().contains(r#""type":"bool_type""#));

        let extra = parse_clear_run(br#"{"dry_run":false,"zzz":1}"#).expect_err("extra");
        assert!(extra.body().contains(r#""type":"extra_forbidden""#));

        let long = parse_clear_run(format!(r#"{{"note":"{}"}}"#, "a".repeat(1001)).as_bytes())
            .expect_err("too long");
        assert!(
            long.body()
                .contains("String should have at most 1000 characters")
        );
    }

    #[test]
    fn bulk_and_partition_validation_follows_pydantic_order() {
        let empty = parse_bulk_body(br#"{}"#).expect_err("one selector required");
        assert!(empty.body().contains(
            "Exactly one of dag_runs (non-empty), partition_key, or a partition date window (partition_date_start / partition_date_end) must be provided."
        ));

        let body = parse_bulk_body(
            br#"{"dag_runs":[{"dag_run_id":"r1"},{"dag_run_id":"r1","state":"success"}]}"#,
        )
        .expect("valid dag runs");
        assert_eq!(body.dag_runs.len(), 2);

        let order = parse_bulk_body(
            br#"{"partition_date_start":"2026-11-20T00:00:00Z","partition_date_end":"2026-11-19T00:00:00Z"}"#,
        )
        .expect_err("order");
        assert!(
            order
                .body()
                .contains("partition_date_start must be on or before partition_date_end.")
        );

        let partitions = parse_clear_partitions(br#"{"run_id":"r1"}"#).expect("valid");
        assert_eq!(partitions.run_id.as_deref(), Some("r1"));
        assert!(!partitions.clear_task_instances);
        assert!(partitions.dry_run);
        let invalid = parse_clear_partitions(br#"{"clear_task_instances":null,"run_id":"r"}"#)
            .expect_err("bool type");
        assert!(invalid.body().contains(r#""type":"bool_type""#));
    }

    #[test]
    fn bulk_entries_follow_the_url_rules() {
        let bulk = parse_bulk_clear(
            "canary",
            br#"{"dag_runs":[{"dag_run_id":"r1"},{"dag_id":"","dag_run_id":"r2"},{"dag_run_id":"r1"}],"note":"n","dry_run":false}"#,
        )
        .expect("valid");
        assert_eq!(
            bulk.entries,
            vec![
                ("canary".to_string(), "r1".to_string()),
                ("canary".to_string(), "r2".to_string()),
            ]
        );
        assert!(!bulk.dry_run);
        let mismatch = parse_bulk_clear(
            "canary",
            br#"{"dag_runs":[{"dag_id":"other","dag_run_id":"r1"}]}"#,
        )
        .expect_err("mismatch");
        assert!(mismatch.body().contains("does not match the URL dag_id"));
        let missing = parse_bulk_clear("~", br#"{"dag_runs":[{"dag_id":"~","dag_run_id":"r1"}]}"#)
            .expect_err("wildcard");
        assert!(missing.body().contains("(missing on dag_run_id: 'r1')."));
        assert_eq!(
            bulk_clear_entities(
                "~",
                br#"{"dag_runs":[{"dag_id":"canary","dag_run_id":"r1"},{"dag_run_id":"r2"}]}"#
            ),
            vec!["canary".to_string()]
        );
        assert_eq!(
            bulk_clear_entities("canary", br#"{"partition_key":"p1"}"#),
            vec!["canary".to_string()]
        );
    }

    #[test]
    fn only_new_returns_nothing_without_a_current_version() {
        let latest = DagTasks::from_dag(
            json!({"tasks": [{"__var": {"task_id": "added", "task_type": "EmptyOperator"}}]}),
            None,
        );
        assert!(new_task_ids_between(None, &latest).is_empty());
        let current = DagTasks::from_dag(
            json!({"tasks": [{"__var": {"task_id": "first", "task_type": "EmptyOperator"}}]}),
            None,
        );
        assert_eq!(new_task_ids_between(Some(&current), &latest), vec!["added"]);
    }

    #[test]
    fn dag_tasks_fold_mapped_partial_kwargs_and_client_defaults() {
        let dag = json!({"tasks": [
            {"__var": {
                "task_id": "mapped", "task_type": "_PythonDecoratedOperator", "_is_mapped": true,
                "downstream_task_ids": ["sink"],
                "partial_kwargs": {
                    "retries": 3, "pool": "edge_pool", "pool_slots": 2, "queue": "edge_queue",
                    "priority_weight": 5,
                    "executor_config": {"__type": "dict", "__var": {"answer": "v1"}}
                }
            }},
            {"__var": {"task_id": "sink", "task_type": "EmptyOperator", "priority_weight": 2}}
        ]});
        let defaults = json!({"tasks": {"retries": 4}});
        let tasks = DagTasks::from_dag(dag, Some(&defaults));
        let mapped = tasks.get("mapped").expect("mapped task");
        assert_eq!(task_retries(mapped), 3);
        assert_eq!(task_string(mapped, "pool", ""), "edge_pool");
        assert_eq!(task_string(mapped, "queue", ""), "edge_queue");
        assert_eq!(mapped.get("pool_slots").and_then(Value::as_f64), Some(2.0));
        assert_eq!(compute_priority_weight(mapped, &tasks), 7);
        assert!(task_has_executor_config(mapped));
        let sink = tasks.get("sink").expect("sink task");
        assert_eq!(task_retries(sink), 4);
        assert!(!task_has_executor_config(sink));

        let row = TiRow {
            id: "id".into(),
            task_id: "mapped".into(),
            region_id: SENTINEL.into(),
            region_index: -1,
            state: Some("success".into()),
            try_number: 1,
            max_tries: 3,
            dag_version_id: Some("v1".into()),
            executor_config_present: true,
        };
        assert!(!selected_refresh_config_needs_proxy(
            std::slice::from_ref(&row),
            Some(&tasks),
            Some("v1")
        ));
        assert!(selected_refresh_config_needs_proxy(
            std::slice::from_ref(&row),
            Some(&tasks),
            Some("v2")
        ));
    }
}
