//! `POST /api/v2/backfills` and `POST /api/v2/backfills/dry_run`.
//!
//! Source: `routes/public/backfills.py:280-405`, `models/backfill.py:298-410,664-790` and
//! `serialization/definitions/dag.py:505-560`. The native engine owns body validation, the
//! backfill/run/association rows, reprocessing and the dry-run filter. Built-in timetables are
//! scheduled natively; a custom/plugin timetable runs only its user methods in the bounded
//! `scripts/backfill_timetable_child.py` child.

use std::process::Stdio;
use std::time::Duration;

use chrono::{DateTime, SecondsFormat, Utc};
use serde::Serialize;
use serde_json::{Map, Value, json};
use sqlx::{PgPool, Postgres, Row, Transaction};
use tokio::io::AsyncWriteExt;
use uuid::Uuid;

use crate::backfills::backfill_row;

#[derive(Debug)]
pub enum BackfillError {
    BadRequest(String),
    Unprocessable(String),
    /// The pydantic `detail` array for a bad body.
    Validation(Value),
    NotFound(String),
    Conflict(String),
    ServiceUnavailable(String),
    /// A stored shape or an unconfigured timetable child that goes to the reference proxy.
    Unsupported,
    /// Internal marker for PostgreSQL `lock_not_available`; `create`/`dry_run` map it to 503.
    LockUnavailable,
    Internal(String),
}

impl BackfillError {
    pub fn status(&self) -> u16 {
        match self {
            BackfillError::BadRequest(_) => 400,
            BackfillError::Unprocessable(_) | BackfillError::Validation(_) => 422,
            BackfillError::NotFound(_) => 404,
            BackfillError::Conflict(_) => 409,
            BackfillError::ServiceUnavailable(_) | BackfillError::LockUnavailable => 503,
            BackfillError::Unsupported => 501,
            BackfillError::Internal(_) => 500,
        }
    }

    pub fn body(&self) -> String {
        match self {
            BackfillError::Unsupported => {
                r#"{"detail":"the native backfill create does not cover this request"}"#.to_string()
            }
            BackfillError::LockUnavailable => json!({
                "detail": "Backfill operation could not acquire a database lock because another transaction holds it. Retry the request."
            })
            .to_string(),
            BackfillError::Validation(detail) => json!({"detail": detail}).to_string(),
            BackfillError::BadRequest(detail)
            | BackfillError::Unprocessable(detail)
            | BackfillError::NotFound(detail)
            | BackfillError::Conflict(detail)
            | BackfillError::ServiceUnavailable(detail)
            | BackfillError::Internal(detail) => json!({"detail": detail}).to_string(),
        }
    }
}

fn validation(errors: Vec<Value>) -> BackfillError {
    BackfillError::Validation(Value::Array(errors))
}

fn create_task_instances_error(error: airflow_dags::CreateTaskInstancesError) -> BackfillError {
    match error {
        airflow_dags::CreateTaskInstancesError::Database(error) => internal(error),
        airflow_dags::CreateTaskInstancesError::ExecutorConfig(_) => BackfillError::Unsupported,
        // The hook exception rolls the backfill back, as in 3.4.1.
        airflow_dags::CreateTaskInstancesError::Hook(message) => BackfillError::Internal(message),
    }
}

fn internal(error: sqlx::Error) -> BackfillError {
    if error
        .as_database_error()
        .and_then(|error| error.code())
        .as_deref()
        == Some("55P03")
    {
        BackfillError::LockUnavailable
    } else {
        BackfillError::Internal(error.to_string())
    }
}

fn lock_unavailable(action: &str) -> BackfillError {
    BackfillError::ServiceUnavailable(format!(
        "Backfill {action} could not acquire a database lock because another transaction holds it. Retry the request."
    ))
}

fn is_unique_violation(error: &sqlx::Error) -> bool {
    error
        .as_database_error()
        .and_then(|error| error.code())
        .as_deref()
        == Some("23505")
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ReprocessBehavior {
    Failed,
    Completed,
    None,
}

impl ReprocessBehavior {
    fn as_str(self) -> &'static str {
        match self {
            Self::Failed => "failed",
            Self::Completed => "completed",
            Self::None => "none",
        }
    }
}

#[derive(Debug, Clone)]
pub struct CreateBody {
    pub dag_id: String,
    pub from_date: DateTime<Utc>,
    pub to_date: DateTime<Utc>,
    pub run_backwards: bool,
    pub dag_run_conf: Option<Value>,
    pub reprocess_behavior: ReprocessBehavior,
    pub max_active_runs: i32,
    pub run_on_latest_version: Option<bool>,
    pub drain_dag: bool,
}

const ALLOWED_FIELDS: [&str; 9] = [
    "dag_id",
    "from_date",
    "to_date",
    "run_backwards",
    "dag_run_conf",
    "reprocess_behavior",
    "max_active_runs",
    "run_on_latest_version",
    "drain_dag",
];

const FORBIDDEN_KEYS: [&str; 8] = [
    "__classname__",
    "__version__",
    "__data__",
    "__id__",
    "__cache__",
    "__type",
    "__source",
    "__var",
];

fn missing_field(name: &str, body: &Map<String, Value>) -> Value {
    json!({
        "type": "missing",
        "loc": ["body", name],
        "msg": "Field required",
        "input": Value::Object(body.clone()),
    })
}

fn parse_body_map(bytes: &[u8]) -> Result<Map<String, Value>, BackfillError> {
    match airflow_dags::api_error::parse_body(bytes) {
        Ok(body) => Ok(body),
        Err(airflow_dags::api_error::ApiError::Unprocessable(detail)) => {
            Err(BackfillError::Validation(detail))
        }
        Err(err) => Err(BackfillError::Internal(err.body())),
    }
}

fn datetime_type_error(name: &str, value: &Value) -> Value {
    airflow_dags::api_error::field_error(
        "datetime_type",
        name,
        "Input should be a valid datetime",
        value,
    )
}

fn parse_datetime_value(value: &Value) -> Option<DateTime<Utc>> {
    match value {
        Value::String(text) => airflow_dags::api_error::as_datetime(&Value::String(text.clone())),
        Value::Number(number) => {
            let seconds = number.as_f64()?;
            if !seconds.is_finite() {
                return None;
            }
            let whole = seconds.trunc() as i64;
            let nanos = ((seconds.fract().abs() * 1_000_000_000.0).round() as u32).min(999_999_999);
            DateTime::from_timestamp(whole, nanos)
        }
        _ => None,
    }
}

fn parse_datetime_field(
    body: &Map<String, Value>,
    name: &str,
    errors: &mut Vec<Value>,
) -> Option<DateTime<Utc>> {
    let Some(value) = body.get(name) else {
        errors.push(missing_field(name, body));
        return None;
    };
    if let Some(parsed) = parse_datetime_value(value) {
        return Some(parsed);
    }
    if matches!(value, Value::String(_) | Value::Number(_)) {
        errors.push(airflow_dags::api_error::datetime_error(name, value));
    } else {
        errors.push(datetime_type_error(name, value));
    }
    None
}

fn bool_value(value: &Value) -> Result<Option<bool>, &'static str> {
    match value {
        Value::Bool(value) => Ok(Some(*value)),
        Value::Number(number) if number.as_f64() == Some(0.0) => Ok(Some(false)),
        Value::Number(number) if number.as_f64() == Some(1.0) => Ok(Some(true)),
        Value::String(text) => match text.to_ascii_lowercase().as_str() {
            "1" | "on" | "t" | "true" | "y" | "yes" => Ok(Some(true)),
            "0" | "off" | "f" | "false" | "n" | "no" => Ok(Some(false)),
            _ => Err("bool_parsing"),
        },
        Value::Null | Value::Array(_) | Value::Object(_) => Err("bool_type"),
        _ => Err("bool_parsing"),
    }
}

fn bool_error(name: &str, kind: &str, value: &Value) -> Value {
    if kind == "bool_type" {
        airflow_dags::api_error::field_error(
            "bool_type",
            name,
            "Input should be a valid boolean",
            value,
        )
    } else {
        airflow_dags::api_error::bool_error(name, value)
    }
}

fn parse_bool_field(
    body: &Map<String, Value>,
    name: &str,
    default: bool,
    errors: &mut Vec<Value>,
) -> bool {
    let Some(value) = body.get(name) else {
        return default;
    };
    match bool_value(value) {
        Ok(Some(flag)) => flag,
        Ok(None) => default,
        Err(kind) => {
            errors.push(bool_error(name, kind, value));
            default
        }
    }
}

fn enum_error(name: &str, value: &Value) -> Value {
    let expected = "'failed', 'completed' or 'none'";
    let mut error = airflow_dags::api_error::field_error(
        "enum",
        name,
        &format!("Input should be {expected}"),
        value,
    );
    error
        .as_object_mut()
        .expect("field error is an object")
        .insert("ctx".into(), json!({"expected": expected}));
    error
}

fn parse_int_value(value: &Value) -> Result<i64, &'static str> {
    match value {
        Value::Bool(flag) => Ok(i64::from(*flag)),
        Value::Number(number) => {
            if let Some(integer) = number.as_i64() {
                return Ok(integer);
            }
            let float = number.as_f64().ok_or("int_type")?;
            if !float.is_finite() {
                return Err("int_type");
            }
            if float.fract() != 0.0 {
                return Err("int_from_float");
            }
            Ok(float as i64)
        }
        Value::String(text) => airflow_dags::api_error::normalize_int_text(text)
            .and_then(|text| text.parse::<i64>().ok())
            .ok_or("int_parsing"),
        _ => Err("int_type"),
    }
}

fn int_error(name: &str, kind: &str, value: &Value) -> Value {
    match kind {
        "int_from_float" => airflow_dags::api_error::field_error(
            "int_from_float",
            name,
            "Input should be a valid integer, got a number with a fractional part",
            value,
        ),
        "int_parsing" => airflow_dags::api_error::field_error(
            "int_parsing",
            name,
            "Input should be a valid integer, unable to parse string as an integer",
            value,
        ),
        _ => airflow_dags::api_error::field_error(
            "int_type",
            name,
            "Input should be a valid integer",
            value,
        ),
    }
}

fn find_reserved_keys(value: &Value, path: String) -> Option<(String, Vec<&'static str>)> {
    match value {
        Value::Object(map) => {
            let mut found: Vec<&'static str> = FORBIDDEN_KEYS
                .iter()
                .copied()
                .filter(|key| map.contains_key(*key))
                .collect();
            if !found.is_empty() {
                found.sort_unstable();
                return Some((path, found));
            }
            for (key, item) in map {
                if let Some(hit) = find_reserved_keys(item, format!("{path}.{key}")) {
                    return Some(hit);
                }
            }
            None
        }
        Value::Array(items) => {
            for (index, item) in items.iter().enumerate() {
                if let Some(hit) = find_reserved_keys(item, format!("{path}[{index}]")) {
                    return Some(hit);
                }
            }
            None
        }
        _ => None,
    }
}

fn reserved_conf_error(conf: &Value) -> Option<Value> {
    let (path, keys) = find_reserved_keys(conf, "dag_run_conf".into())?;
    let message = format!(
        "{path} contains reserved serialization keys: {}. These keys are reserved for internal use.",
        keys.join(", ")
    );
    Some(json!({
        "type": "value_error",
        "loc": ["body", "dag_run_conf"],
        "msg": format!("Value error, {message}"),
        "input": conf,
        "ctx": {"error": {}},
    }))
}

pub fn parse_create_body(bytes: &[u8]) -> Result<CreateBody, BackfillError> {
    let body = parse_body_map(bytes)?;
    let mut errors = Vec::new();

    let dag_id = match body.get("dag_id") {
        Some(Value::String(value)) => Some(value.clone()),
        Some(other) => {
            errors.push(airflow_dags::api_error::field_error(
                "string_type",
                "dag_id",
                "Input should be a valid string",
                other,
            ));
            None
        }
        None => {
            errors.push(missing_field("dag_id", &body));
            None
        }
    };
    let from_date = parse_datetime_field(&body, "from_date", &mut errors);
    let to_date = parse_datetime_field(&body, "to_date", &mut errors);
    let run_backwards = parse_bool_field(&body, "run_backwards", false, &mut errors);

    let dag_run_conf = match body.get("dag_run_conf") {
        None | Some(Value::Null) => None,
        Some(value @ Value::Object(_)) => {
            if let Some(error) = reserved_conf_error(value) {
                errors.push(error);
            }
            Some(value.clone())
        }
        Some(value) => {
            errors.push(airflow_dags::api_error::field_error(
                "dict_type",
                "dag_run_conf",
                "Input should be a valid dictionary",
                value,
            ));
            None
        }
    };

    let reprocess_behavior = match body.get("reprocess_behavior") {
        None => Some(ReprocessBehavior::None),
        Some(Value::String(text)) if text == "failed" => Some(ReprocessBehavior::Failed),
        Some(Value::String(text)) if text == "completed" => Some(ReprocessBehavior::Completed),
        Some(Value::String(text)) if text == "none" => Some(ReprocessBehavior::None),
        Some(value) => {
            errors.push(enum_error("reprocess_behavior", value));
            None
        }
    };

    let max_active_runs = match body.get("max_active_runs") {
        None => Some(10),
        Some(value) => match parse_int_value(value) {
            Ok(value) if value < 1 => {
                let mut error = airflow_dags::api_error::field_error(
                    "greater_than_equal",
                    "max_active_runs",
                    "Input should be greater than or equal to 1",
                    value_ref(&body, "max_active_runs"),
                );
                error
                    .as_object_mut()
                    .expect("field error is an object")
                    .insert("ctx".into(), json!({"ge": 1}));
                errors.push(error);
                None
            }
            Ok(value) => i32::try_from(value).ok().or_else(|| {
                errors.push(int_error(
                    "max_active_runs",
                    "int_type",
                    value_ref(&body, "max_active_runs"),
                ));
                None
            }),
            Err(kind) => {
                errors.push(int_error(
                    "max_active_runs",
                    kind,
                    value_ref(&body, "max_active_runs"),
                ));
                None
            }
        },
    };

    let run_on_latest_version = match body.get("run_on_latest_version") {
        None | Some(Value::Null) => None,
        Some(value) => match bool_value(value) {
            Ok(Some(flag)) => Some(flag),
            Ok(None) => None,
            Err(kind) => {
                errors.push(bool_error("run_on_latest_version", kind, value));
                None
            }
        },
    };
    let drain_dag = parse_bool_field(&body, "drain_dag", false, &mut errors);

    errors.extend(airflow_dags::api_error::extra_errors(
        &body,
        &ALLOWED_FIELDS,
    ));
    if !errors.is_empty() {
        return Err(validation(errors));
    }
    Ok(CreateBody {
        dag_id: dag_id.expect("validated dag_id"),
        from_date: from_date.expect("validated from_date"),
        to_date: to_date.expect("validated to_date"),
        run_backwards,
        dag_run_conf,
        reprocess_behavior: reprocess_behavior.expect("validated reprocess_behavior"),
        max_active_runs: max_active_runs.expect("validated max_active_runs"),
        run_on_latest_version,
        drain_dag,
    })
}

fn value_ref<'a>(body: &'a Map<String, Value>, name: &str) -> &'a Value {
    body.get(name).unwrap_or(&Value::Null)
}

#[derive(Debug)]
struct Dag {
    data: Value,
    dag_version_id: String,
    model_allowed_run_types: Option<Value>,
    bundle_version: Option<String>,
}

fn decode_serialized_data(
    raw: Option<sqlx::types::Json<Value>>,
    compressed: Option<Vec<u8>>,
) -> Result<Value, String> {
    let value = if let Some(bytes) = compressed.filter(|bytes| !bytes.is_empty()) {
        airflow_db::decode_compressed_payload(&bytes)?
    } else {
        match raw {
            Some(sqlx::types::Json(value)) => value,
            None => return Err("invalid or missing serialized DAG data".into()),
        }
    };
    if let Value::String(text) = value {
        let parsed: Value = serde_json::from_str(&text).map_err(|err| err.to_string())?;
        return Ok(parsed);
    }
    if value.is_null() {
        return Err("invalid or missing serialized DAG data".into());
    }
    Ok(value)
}

async fn load_dag(pool: &PgPool, dag_id: &str) -> Result<Dag, BackfillError> {
    let row = sqlx::query(
        r#"
        select d.allowed_run_types::text as allowed_run_types, d.bundle_version as bundle_version,
               s.data as data, s.data_compressed as data_compressed, v.id::text as dag_version_id
        from dag d
        join dag_version v on v.dag_id = d.dag_id
        join serialized_dag s on s.dag_version_id = v.id
        where d.dag_id = $1
        order by v.version_number desc
        limit 1
        "#,
    )
    .bind(dag_id)
    .fetch_optional(pool)
    .await
    .map_err(internal)?;
    let Some(row) = row else {
        return Err(BackfillError::NotFound(format!(
            "Could not find dag {dag_id}"
        )));
    };
    let data: Option<sqlx::types::Json<Value>> = row.try_get("data").map_err(internal)?;
    let compressed: Option<Vec<u8>> = row.try_get("data_compressed").map_err(internal)?;
    let data = decode_serialized_data(data, compressed).map_err(BackfillError::Internal)?;
    let allowed_text: Option<String> = row.try_get("allowed_run_types").map_err(internal)?;
    let model_allowed_run_types = allowed_text
        .map(|text| serde_json::from_str::<Value>(&text).map_err(|err| err.to_string()))
        .transpose()
        .map_err(BackfillError::Internal)?;
    Ok(Dag {
        data,
        dag_version_id: row.try_get("dag_version_id").map_err(internal)?,
        model_allowed_run_types,
        bundle_version: row.try_get("bundle_version").map_err(internal)?,
    })
}

fn dag_object(dag: &Dag) -> Result<&Map<String, Value>, BackfillError> {
    dag.data
        .get("dag")
        .and_then(Value::as_object)
        .ok_or_else(|| BackfillError::Internal("invalid serialized Dag".into()))
}

fn serialized_allowed_run_types(dag: &Dag, dag_id: &str) -> Result<(), BackfillError> {
    let Some(value) = dag_object(dag)?.get("allowed_run_types") else {
        return Ok(());
    };
    if value.is_null() {
        return Ok(());
    }
    let allowed = value
        .as_array()
        .is_some_and(|types| types.iter().any(|value| value.as_str() == Some("backfill")));
    if allowed {
        Ok(())
    } else {
        Err(BackfillError::BadRequest(format!(
            "Dag with dag_id: '{dag_id}' does not allow backfill runs"
        )))
    }
}

fn model_allowed_run_types(dag: &Dag, dag_id: &str) -> Result<(), BackfillError> {
    let Some(types) = &dag.model_allowed_run_types else {
        return Ok(());
    };
    if types.is_null() {
        return Ok(());
    }
    let allowed = types
        .as_array()
        .is_some_and(|types| types.iter().any(|value| value.as_str() == Some("backfill")));
    if allowed {
        Ok(())
    } else {
        Err(BackfillError::BadRequest(format!(
            "Dag with dag_id: '{dag_id}' does not allow backfill runs"
        )))
    }
}

fn is_builtin_timetable_type(value: &Value) -> bool {
    let Some(kind) = value.get("__type").and_then(Value::as_str) else {
        return false;
    };
    let canonical = match kind.strip_prefix("airflow.sdk.definitions.timetables.") {
        Some(rest) => format!("airflow.timetables.{rest}"),
        None => kind.to_string(),
    };
    match canonical.as_str() {
        "airflow.timetables.assets.AssetOrTimeSchedule"
        | "airflow.timetables.assets.AssetAndTimeSchedule" => value
            .get("__var")
            .and_then(|var| var.get("timetable"))
            .is_some_and(is_builtin_timetable_type),
        "airflow.timetables.simple.NullTimetable"
        | "airflow.timetables.simple.PartitionedAtRuntime"
        | "airflow.timetables.simple.AssetTriggeredTimetable"
        | "airflow.timetables.simple.PartitionedAssetTimetable"
        | "airflow.timetables.simple.OnceTimetable"
        | "airflow.timetables.simple.ContinuousTimetable"
        | "airflow.timetables.trigger.CronTriggerTimetable"
        | "airflow.timetables.trigger.CronPartitionTimetable"
        | "airflow.timetables.trigger.DeltaTriggerTimetable"
        | "airflow.timetables.trigger.MultipleCronTriggerTimetable"
        | "airflow.timetables.interval.CronDataIntervalTimetable"
        | "airflow.timetables.interval.DeltaDataIntervalTimetable"
        | "airflow.timetables.events.EventsTimetable" => true,
        _ => false,
    }
}

enum TimetableSource {
    Builtin(Box<airflow_timetable::Timetable>),
    Custom,
}

struct Plan {
    source: TimetableSource,
    periodic: bool,
    partitioned: bool,
    infos: Vec<airflow_timetable::RunInfo>,
    run_ids: Vec<String>,
}

fn parse_iso(value: &Value) -> Option<DateTime<Utc>> {
    let text = value.as_str()?;
    DateTime::parse_from_rfc3339(text)
        .ok()
        .map(|value| value.with_timezone(&Utc))
}

fn parse_child_infos(answer: &Value) -> Result<Vec<airflow_timetable::RunInfo>, BackfillError> {
    let infos = answer
        .get("infos")
        .and_then(Value::as_array)
        .ok_or_else(|| BackfillError::Internal("timetable child returned no infos".into()))?;
    let mut out = Vec::with_capacity(infos.len());
    for info in infos {
        let run_after = info.get("run_after").and_then(parse_iso).ok_or_else(|| {
            BackfillError::Internal("timetable child returned a bad run_after".into())
        })?;
        let logical_date = match info.get("logical_date") {
            None | Some(Value::Null) => None,
            Some(value) => Some(parse_iso(value).ok_or_else(|| {
                BackfillError::Internal("timetable child returned a bad logical_date".into())
            })?),
        };
        let data_interval_start = match info.get("data_interval_start") {
            None | Some(Value::Null) => None,
            Some(value) => Some(parse_iso(value).ok_or_else(|| {
                BackfillError::Internal("timetable child returned a bad interval start".into())
            })?),
        };
        let data_interval_end = match info.get("data_interval_end") {
            None | Some(Value::Null) => None,
            Some(value) => Some(parse_iso(value).ok_or_else(|| {
                BackfillError::Internal("timetable child returned a bad interval end".into())
            })?),
        };
        let partition_date = match info.get("partition_date") {
            None | Some(Value::Null) => None,
            Some(value) => Some(parse_iso(value).ok_or_else(|| {
                BackfillError::Internal("timetable child returned a bad partition_date".into())
            })?),
        };
        out.push(airflow_timetable::RunInfo {
            logical_date,
            data_interval_start,
            data_interval_end,
            run_after,
            partition_key: info
                .get("partition_key")
                .and_then(Value::as_str)
                .map(str::to_string),
            partition_date,
        });
    }
    Ok(out)
}

fn timetable_child_command(value: Option<String>) -> Result<String, BackfillError> {
    match value {
        Some(command) if !command.trim().is_empty() => Ok(command),
        _ => Err(BackfillError::Unsupported),
    }
}

async fn run_timetable_child(request: &Value) -> Result<Value, BackfillError> {
    let command = timetable_child_command(std::env::var("RUST_API_BACKFILL_CHILD").ok())?;
    let mut child = tokio::process::Command::new("sh")
        .arg("-c")
        .arg(&command)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .kill_on_drop(true)
        .spawn()
        .map_err(|err| BackfillError::Internal(format!("backfill timetable child: {err}")))?;
    if let Some(mut stdin) = child.stdin.take() {
        stdin
            .write_all(request.to_string().as_bytes())
            .await
            .map_err(|err| BackfillError::Internal(format!("backfill timetable child: {err}")))?;
    }
    let output = tokio::time::timeout(Duration::from_secs(120), child.wait_with_output())
        .await
        .map_err(|_| BackfillError::Internal("backfill timetable child timed out".into()))?
        .map_err(|err| BackfillError::Internal(format!("backfill timetable child: {err}")))?;
    let stdout = String::from_utf8_lossy(&output.stdout);
    let line = stdout
        .lines()
        .rev()
        .find(|line| !line.trim().is_empty())
        .unwrap_or("");
    let answer: Value = serde_json::from_str(line).map_err(|_| {
        BackfillError::Internal(format!(
            "backfill timetable child: {}",
            String::from_utf8_lossy(&output.stderr).trim()
        ))
    })?;
    if let Some(status) = answer.get("status").and_then(Value::as_u64) {
        let detail = answer
            .get("detail")
            .and_then(Value::as_str)
            .unwrap_or("backfill timetable child failed")
            .to_string();
        return Err(match status {
            400 => BackfillError::BadRequest(detail),
            404 => BackfillError::NotFound(detail),
            409 => BackfillError::Conflict(detail),
            _ => BackfillError::Internal(detail),
        });
    }
    Ok(answer)
}

/// One child spawn at most per request, and only for a non-built-in timetable.
async fn prepare_plan(
    dag: &Dag,
    body: &CreateBody,
    generate_run_ids: bool,
) -> Result<Plan, BackfillError> {
    let timetable = dag_object(dag)?
        .get("timetable")
        .cloned()
        .ok_or_else(|| BackfillError::Internal("serialized Dag has no timetable".into()))?;
    if is_builtin_timetable_type(&timetable) {
        let timetable = airflow_timetable::Timetable::from_serialized(&timetable)
            .map_err(|err| BackfillError::Internal(err.to_string()))?;
        let periodic = timetable.periodic();
        let partitioned = timetable.partitioned();
        return Ok(Plan {
            source: TimetableSource::Builtin(Box::new(timetable)),
            periodic,
            partitioned,
            infos: Vec::new(),
            run_ids: Vec::new(),
        });
    }
    let request = json!({
        "mode": "backfill_plan",
        "timetable": timetable,
        "from_date": python_iso(&body.from_date),
        "to_date": python_iso(&body.to_date),
        "generate_run_ids": generate_run_ids,
    });
    let answer = run_timetable_child(&request).await?;
    let periodic = answer
        .get("periodic")
        .and_then(Value::as_bool)
        .ok_or_else(|| {
            BackfillError::Internal("timetable child returned no periodic flag".into())
        })?;
    let partitioned = answer
        .get("partitioned")
        .and_then(Value::as_bool)
        .unwrap_or(false);
    let infos = if periodic {
        parse_child_infos(&answer)?
    } else {
        Vec::new()
    };
    let run_ids = answer
        .get("run_ids")
        .and_then(Value::as_array)
        .map(|ids| {
            ids.iter()
                .map(|id| {
                    id.as_str().map(str::to_string).ok_or_else(|| {
                        BackfillError::Internal("timetable child returned a bad run id".into())
                    })
                })
                .collect::<Result<Vec<_>, _>>()
        })
        .transpose()?
        .unwrap_or_default();
    Ok(Plan {
        source: TimetableSource::Custom,
        periodic,
        partitioned,
        infos,
        run_ids,
    })
}

fn non_periodic(body: &CreateBody) -> BackfillError {
    BackfillError::Unprocessable(format!(
        "{} has a non-periodic schedule that does not support backfills",
        body.dag_id
    ))
}

fn depends_on_past(dag: &Dag) -> bool {
    dag.data
        .get("dag")
        .and_then(|dag| dag.get("tasks"))
        .and_then(Value::as_array)
        .is_some_and(|tasks| {
            tasks.iter().any(|task| {
                let Some(var) = task.get("__var") else {
                    return false;
                };
                var.get("depends_on_past")
                    .is_some_and(|value| value == &Value::Bool(true))
                    || var
                        .get("partial_kwargs")
                        .and_then(|partial| partial.get("depends_on_past"))
                        .is_some_and(|value| value == &Value::Bool(true))
            })
        })
}

fn validate(dag: &Dag, body: &CreateBody) -> Result<(), BackfillError> {
    if body.from_date > body.to_date {
        return Err(BackfillError::Unprocessable(format!(
            "from_date ({}) must not be after to_date ({}).",
            python_iso(&body.from_date),
            python_iso(&body.to_date)
        )));
    }
    let now = Utc::now();
    if body.from_date >= now && body.to_date >= now {
        return Err(BackfillError::Unprocessable(
            "Backfill cannot be executed for future dates.".to_string(),
        ));
    }
    if depends_on_past(dag) {
        if body.run_backwards {
            return Err(BackfillError::Unprocessable(
                "Backfill cannot be run in reverse when the Dag has tasks where depends_on_past=True."
                    .to_string(),
            ));
        }
        if body.reprocess_behavior == ReprocessBehavior::None {
            return Err(BackfillError::Unprocessable(
                "Dag has tasks for which depends_on_past=True. You must set reprocess behavior to reprocess completed or reprocess failed."
                    .to_string(),
            ));
        }
    }
    if let Some(conf) = &body.dag_run_conf {
        validate_conf(dag, conf)?;
    }
    Ok(())
}

fn decode_serialization_value(value: &Value) -> Value {
    match value {
        Value::Array(items) => Value::Array(items.iter().map(decode_serialization_value).collect()),
        Value::Object(map) => {
            let Some(kind) = map.get("__type").and_then(Value::as_str) else {
                return Value::Object(map.clone());
            };
            let Some(var) = map.get("__var") else {
                return Value::Object(map.clone());
            };
            match kind {
                "dict" => match var {
                    Value::Object(entries) => Value::Object(
                        entries
                            .iter()
                            .map(|(key, item)| (key.clone(), decode_serialization_value(item)))
                            .collect(),
                    ),
                    _ => value.clone(),
                },
                "list" | "tuple" | "set" => match var {
                    Value::Array(items) => {
                        Value::Array(items.iter().map(decode_serialization_value).collect())
                    }
                    _ => value.clone(),
                },
                "int" | "float" | "bool" | "str" | "string" => var.clone(),
                _ => value.clone(),
            }
        }
        other => other.clone(),
    }
}

type ParamSpec = (Value, Value);

fn decode_serialized_params(dag: &Dag) -> Result<Vec<(String, ParamSpec)>, BackfillError> {
    let Some(params) = dag_object(dag)?.get("params") else {
        return Ok(Vec::new());
    };
    if params.is_null() {
        return Ok(Vec::new());
    }
    let pairs: Vec<(String, Value)> = match params {
        Value::Array(items) => {
            let mut out = Vec::with_capacity(items.len());
            for item in items {
                let Value::Array(pair) = item else {
                    return Err(BackfillError::Internal("invalid serialized params".into()));
                };
                if pair.len() != 2 {
                    return Err(BackfillError::Internal("invalid serialized params".into()));
                }
                let name = match &pair[0] {
                    Value::String(name) => name.clone(),
                    Value::Null => "None".into(),
                    Value::Bool(true) => "True".into(),
                    Value::Bool(false) => "False".into(),
                    Value::Number(number) => number.to_string(),
                    other => other.to_string(),
                };
                out.push((name, pair[1].clone()));
            }
            out
        }
        Value::Object(map) => map
            .iter()
            .map(|(key, value)| (key.clone(), value.clone()))
            .collect(),
        _ => return Err(BackfillError::Internal("invalid serialized params".into())),
    };
    let mut out = Vec::with_capacity(pairs.len());
    for (name, value) in pairs {
        let (default, schema) = match &value {
            Value::Object(map) if map.contains_key("__class") => {
                let default = map
                    .get("default")
                    .map(decode_serialization_value)
                    .unwrap_or(Value::Null);
                let schema = map
                    .get("schema")
                    .map(decode_serialization_value)
                    .unwrap_or_else(|| json!({}));
                let schema = if schema.is_null() { json!({}) } else { schema };
                if !schema.is_object() {
                    return Err(BackfillError::Internal("invalid param schema".into()));
                }
                (default, schema)
            }
            other => (other.clone(), json!({})),
        };
        out.push((name, (default, schema)));
    }
    Ok(out)
}

fn jsonschema_type_matches(value: &Value, kind: &str) -> bool {
    match kind {
        "null" => value.is_null(),
        "boolean" => value.is_boolean(),
        // jsonschema treats bool (and floats) as not integers.
        "integer" => value.is_i64() || value.is_u64(),
        "number" => value.is_number(),
        "string" => value.is_string(),
        "array" => value.is_array(),
        "object" => value.is_object(),
        _ => true,
    }
}

fn python_repr_string(text: &str) -> String {
    let mut out = String::from("'");
    for ch in text.chars() {
        match ch {
            '\\' => out.push_str("\\\\"),
            '\'' => out.push_str("\\'"),
            '\n' => out.push_str("\\n"),
            '\r' => out.push_str("\\r"),
            '\t' => out.push_str("\\t"),
            other => out.push(other),
        }
    }
    out.push('\'');
    out
}

/// Python's `repr` for the JSON values a param schema or instance carries.
fn python_repr(value: &Value) -> String {
    match value {
        Value::Null => "None".into(),
        Value::Bool(true) => "True".into(),
        Value::Bool(false) => "False".into(),
        Value::Number(number) => number.to_string(),
        Value::String(text) => python_repr_string(text),
        Value::Array(items) => format!(
            "[{}]",
            items.iter().map(python_repr).collect::<Vec<_>>().join(", ")
        ),
        Value::Object(map) => format!(
            "{{{}}}",
            map.iter()
                .map(|(key, item)| format!("{}: {}", python_repr_string(key), python_repr(item)))
                .collect::<Vec<_>>()
                .join(", ")
        ),
    }
}

fn jsonschema_failure(
    validator: &str,
    message: String,
    schema: &Value,
    instance: &Value,
) -> String {
    format!(
        "{message}\n\nFailed validating '{validator}' in schema:\n    {}\n\nOn instance:\n    {}",
        python_repr(schema),
        python_repr(instance)
    )
}

fn jsonschema_validate(value: &Value, schema: &Value) -> Result<(), String> {
    let Some(schema_map) = schema.as_object() else {
        return Ok(());
    };
    if let Some(kind) = schema_map.get("type") {
        let matches = match kind {
            Value::String(kind) => jsonschema_type_matches(value, kind),
            Value::Array(kinds) => kinds
                .iter()
                .filter_map(Value::as_str)
                .any(|kind| jsonschema_type_matches(value, kind)),
            _ => true,
        };
        if !matches {
            let expected = match kind {
                Value::String(kind) => python_repr_string(kind),
                Value::Array(kinds) => kinds
                    .iter()
                    .filter_map(Value::as_str)
                    .map(python_repr_string)
                    .collect::<Vec<_>>()
                    .join(", "),
                other => python_repr(other),
            };
            let message = format!("{} is not of type {expected}", python_repr(value));
            return Err(jsonschema_failure("type", message, schema, value));
        }
    }
    if let Some(values) = schema_map.get("enum").and_then(Value::as_array)
        && !values.iter().any(|item| item == value)
    {
        let message = format!(
            "{} is not one of {}",
            python_repr(value),
            python_repr(&Value::Array(values.clone()))
        );
        return Err(jsonschema_failure("enum", message, schema, value));
    }
    if let Some(expected) = schema_map.get("const")
        && value != expected
    {
        let message = format!("{} was expected", python_repr(expected));
        return Err(jsonschema_failure("const", message, schema, value));
    }
    if let Some(number) = value.as_f64() {
        for validator in ["minimum", "maximum", "exclusiveMinimum", "exclusiveMaximum"] {
            let Some(bound) = schema_map.get(validator) else {
                continue;
            };
            let Some(bound_number) = bound.as_f64() else {
                continue;
            };
            let (failed, wording) = match validator {
                "minimum" => (number < bound_number, "less than the minimum of"),
                "maximum" => (number > bound_number, "greater than the maximum of"),
                "exclusiveMinimum" => (
                    number <= bound_number,
                    "less than or equal to the minimum of",
                ),
                _ => (
                    number >= bound_number,
                    "greater than or equal to the maximum of",
                ),
            };
            if failed {
                let message = format!("{} is {wording} {}", python_repr(value), python_repr(bound));
                return Err(jsonschema_failure(validator, message, schema, value));
            }
        }
    }
    if let Some(text) = value.as_str() {
        if let Some(min) = schema_map.get("minLength").and_then(Value::as_u64)
            && (text.chars().count() as u64) < min
        {
            let message = format!("{} is too short", python_repr(value));
            return Err(jsonschema_failure("minLength", message, schema, value));
        }
        if let Some(max) = schema_map.get("maxLength").and_then(Value::as_u64)
            && (text.chars().count() as u64) > max
        {
            let message = format!("{} is too long", python_repr(value));
            return Err(jsonschema_failure("maxLength", message, schema, value));
        }
    }
    if let Some(items) = value.as_array() {
        if let Some(min) = schema_map.get("minItems").and_then(Value::as_u64)
            && (items.len() as u64) < min
        {
            let message = format!("{} is too short", python_repr(value));
            return Err(jsonschema_failure("minItems", message, schema, value));
        }
        if let Some(max) = schema_map.get("maxItems").and_then(Value::as_u64)
            && (items.len() as u64) > max
        {
            let message = format!("{} is too long", python_repr(value));
            return Err(jsonschema_failure("maxItems", message, schema, value));
        }
        if let Some(item_schema) = schema_map.get("items") {
            for item in items {
                jsonschema_validate(item, item_schema)?;
            }
        }
    }
    if let Some(object) = value.as_object() {
        if let Some(required) = schema_map.get("required").and_then(Value::as_array) {
            for key in required.iter().filter_map(Value::as_str) {
                if !object.contains_key(key) {
                    let message = format!("{} is a required property", python_repr_string(key));
                    return Err(jsonschema_failure("required", message, schema, value));
                }
            }
        }
        if let Some(properties) = schema_map.get("properties").and_then(Value::as_object) {
            for (key, item) in object {
                if let Some(prop_schema) = properties.get(key) {
                    jsonschema_validate(item, prop_schema)?;
                } else if let Some(additional) = schema_map.get("additionalProperties") {
                    if additional == &Value::Bool(false) {
                        let message = format!(
                            "Additional properties are not allowed ({} was unexpected)",
                            python_repr_string(key)
                        );
                        return Err(jsonschema_failure(
                            "additionalProperties",
                            message,
                            schema,
                            value,
                        ));
                    }
                    if additional.is_object() {
                        jsonschema_validate(item, additional)?;
                    }
                }
            }
        }
    }
    if let Some(any_of) = schema_map.get("anyOf").and_then(Value::as_array)
        && !any_of
            .iter()
            .any(|sub| jsonschema_validate(value, sub).is_ok())
    {
        let message = format!(
            "{} is not valid under any of the given schemas",
            python_repr(value)
        );
        return Err(jsonschema_failure("anyOf", message, schema, value));
    }
    Ok(())
}

fn validate_conf(dag: &Dag, conf: &Value) -> Result<(), BackfillError> {
    let Value::Object(conf) = conf else {
        return Ok(());
    };
    let mut params = decode_serialized_params(dag)?;
    for (key, value) in conf {
        if let Some((_, (existing, _))) = params.iter_mut().find(|(name, _)| name == key) {
            *existing = value.clone();
        } else {
            params.push((key.clone(), (value.clone(), json!({}))));
        }
    }
    for (name, (value, schema)) in params {
        if let Err(error) = jsonschema_validate(&value, &schema) {
            return Err(BackfillError::Unprocessable(format!(
                "Invalid input for param {name}: {error}"
            )));
        }
    }
    Ok(())
}

fn compute_infos(plan: &mut Plan, body: &CreateBody) -> Result<(), BackfillError> {
    if !plan.periodic {
        return Err(non_periodic(body));
    }
    if matches!(plan.source, TimetableSource::Builtin(_)) {
        let TimetableSource::Builtin(timetable) = &plan.source else {
            unreachable!()
        };
        plan.infos = timetable
            .run_infos_between(body.from_date, body.to_date)
            .map_err(|err| BackfillError::Internal(err.to_string()))?;
    }
    let now = Utc::now();
    if !plan.partitioned {
        plan.infos
            .retain(|info| info.data_interval_end.is_some_and(|end| end < now));
    }
    if body.run_backwards {
        plan.infos.reverse();
        plan.run_ids.reverse();
    }
    Ok(())
}

/// `DagRun.generate_run_id(DagRunType.BACKFILL_JOB, ...)` (`models/dagrun.py:993-1006`).
fn run_id(info: &airflow_timetable::RunInfo) -> String {
    if info.logical_date.is_some() {
        format!("backfill__{}", python_iso(&info.run_after))
    } else {
        format!(
            "backfill__{}_{}",
            python_iso(&info.run_after),
            random_suffix()
        )
    }
}

fn random_suffix() -> String {
    const ALPHABET: &[u8] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789";
    Uuid::new_v4()
        .as_bytes()
        .iter()
        .take(8)
        .map(|byte| ALPHABET[*byte as usize % ALPHABET.len()] as char)
        .collect()
}

/// `CronPartitionTimetable.generate_run_id` (`timetables/trigger.py:588-598`).
fn partition_run_id(info: &airflow_timetable::RunInfo) -> String {
    let mut suffix = python_iso(&info.run_after);
    if let Some(key) = info.partition_key.as_deref()
        && !key.is_empty()
    {
        suffix = format!("{suffix}__{key}");
    }
    format!("backfill__{suffix}__{}", random_suffix())
}

/// `_get_dag_run_no_create_reason` (`models/backfill.py:328-341`).
fn no_create_reason(state: Option<&str>, behavior: ReprocessBehavior) -> Option<&'static str> {
    match state {
        Some("success") | Some("failed") => match behavior {
            ReprocessBehavior::None => Some("already exists"),
            ReprocessBehavior::Failed if state != Some("failed") => Some("already exists"),
            _ => None,
        },
        _ => Some("in flight"),
    }
}

#[derive(Clone)]
struct LatestRun {
    id: i32,
    run_id: String,
    state: Option<String>,
}

async fn latest_run(
    tx: &mut Transaction<'_, Postgres>,
    dag_id: &str,
    logical_date: Option<DateTime<Utc>>,
    partition_date: Option<DateTime<Utc>>,
) -> Result<Option<LatestRun>, sqlx::Error> {
    let row = sqlx::query(
        r#"
        select id, run_id, state
          from dag_run
         where dag_id = $1
           and ($2::timestamptz is null or logical_date = $2::timestamptz)
           and ($3::timestamptz is null or partition_date = $3::timestamptz)
         order by (start_date is null), start_date desc
         limit 1
        "#,
    )
    .bind(dag_id)
    .bind(logical_date)
    .bind(partition_date)
    .fetch_optional(&mut **tx)
    .await?;
    let Some(row) = row else { return Ok(None) };
    Ok(Some(LatestRun {
        id: row.try_get("id")?,
        run_id: row.try_get("run_id")?,
        state: row.try_get("state")?,
    }))
}

fn carrier() -> Value {
    let trace = Uuid::new_v4().simple().to_string();
    let span = Uuid::new_v4().simple().to_string();
    json!({"__var": {"traceparent": format!("00-{trace}-{}-01", &span[..16])}, "__type": "dict"})
}

async fn insert_association(
    tx: &mut Transaction<'_, Postgres>,
    backfill_id: i32,
    dag_run_id: Option<i32>,
    info: &airflow_timetable::RunInfo,
    sort_ordinal: i32,
    exception_reason: Option<&str>,
) -> Result<(), sqlx::Error> {
    sqlx::query(
        "insert into backfill_dag_run \
         (backfill_id, dag_run_id, exception_reason, logical_date, partition_key, sort_ordinal) \
         values ($1, $2, $3, $4, $5, $6)",
    )
    .bind(backfill_id)
    .bind(dag_run_id)
    .bind(exception_reason)
    .bind(info.logical_date)
    .bind(&info.partition_key)
    .bind(sort_ordinal)
    .execute(&mut **tx)
    .await
    .map(|_| ())
}

struct RunInsert<'a> {
    dag_id: &'a str,
    run_id: &'a str,
    logical_date: Option<DateTime<Utc>>,
    partition_key: Option<&'a str>,
    partition_date: Option<DateTime<Utc>>,
    run_after: DateTime<Utc>,
    data_interval_start: Option<DateTime<Utc>>,
    data_interval_end: Option<DateTime<Utc>>,
    conf: Value,
    triggering_user_name: &'a str,
    backfill_id: i32,
    dag_version_id: &'a str,
    bundle_version: Option<&'a str>,
    now: DateTime<Utc>,
}

async fn insert_run(
    tx: &mut Transaction<'_, Postgres>,
    run: RunInsert<'_>,
) -> Result<i32, sqlx::Error> {
    sqlx::query_scalar(
        r#"
        insert into dag_run (
            dag_id, queued_at, logical_date, state, run_id, run_type, triggered_by,
            triggering_user_name, conf, data_interval_start, data_interval_end, run_after,
            created_at, updated_at, clear_number, backfill_id, bundle_version, context_carrier,
            created_dag_version_id, partition_key, partition_date, log_template_id
        ) values (
            $1, $15, $2, 'queued', $3, 'backfill', 'BACKFILL',
            $4, $5, $6, $7, $8,
            $15, $15, 0, $9, $10, $11,
            $12::uuid, $13, $14,
            (select coalesce(max(id), 0) from log_template)
        )
        returning id
        "#,
    )
    .bind(run.dag_id)
    .bind(run.logical_date)
    .bind(run.run_id)
    .bind(run.triggering_user_name)
    .bind(sqlx::types::Json(run.conf))
    .bind(run.data_interval_start)
    .bind(run.data_interval_end)
    .bind(run.run_after)
    .bind(run.backfill_id)
    .bind(run.bundle_version)
    .bind(carrier())
    .bind(run.dag_version_id)
    .bind(run.partition_key)
    .bind(run.partition_date)
    .bind(run.now)
    .fetch_one(&mut **tx)
    .await
}

/// Python `datetime.isoformat()` for a UTC datetime (`+00:00`, microseconds when non-zero).
fn python_iso(value: &DateTime<Utc>) -> String {
    let base = value.format("%Y-%m-%dT%H:%M:%S").to_string();
    let micros = value.timestamp_subsec_micros();
    if micros == 0 {
        format!("{base}+00:00")
    } else {
        format!("{base}.{micros:06}+00:00")
    }
}

/// Python `str(datetime)` for a UTC datetime (`space`, `+00:00`).
fn python_str(value: &DateTime<Utc>) -> String {
    let base = value.format("%Y-%m-%d %H:%M:%S").to_string();
    let micros = value.timestamp_subsec_micros();
    if micros == 0 {
        format!("{base}+00:00")
    } else {
        format!("{base}.{micros:06}+00:00")
    }
}

fn python_iso_z(value: &DateTime<Utc>) -> String {
    let base = value.to_rfc3339_opts(SecondsFormat::Micros, true);
    base.replace(".000000Z", "Z")
}

fn resolve_run_on_latest_version(body: &CreateBody, dag: &Dag) -> bool {
    if let Some(value) = body.run_on_latest_version {
        return value;
    }
    if let Some(value) = dag_object(dag)
        .ok()
        .and_then(|dag| dag.get("rerun_with_latest_version"))
        .and_then(Value::as_bool)
    {
        return value;
    }
    airflow_config::get("core", "rerun_with_latest_version")
        .as_deref()
        .and_then(airflow_config::parse_bool)
        .unwrap_or(true)
}

/// Create the backfill, its associations and the queued/reprocessed Runs in one transaction.
pub async fn create(body: &CreateBody, user_name: &str) -> Result<String, BackfillError> {
    create_inner(body, user_name)
        .await
        .map_err(|error| match error {
            BackfillError::LockUnavailable => lock_unavailable("creation"),
            error => error,
        })
}

enum NonPartitionedAction {
    New,
    Skip(&'static str),
    Clear {
        existing: LatestRun,
        prep: airflow_dags::BackfillReprocess,
    },
}

fn clear_error(error: airflow_dags::ClearError) -> BackfillError {
    match error {
        airflow_dags::ClearError::Sqlx(error) => internal(error),
        airflow_dags::ClearError::Conflict(detail) => BackfillError::Conflict(detail.to_string()),
    }
}

async fn create_inner(body: &CreateBody, user_name: &str) -> Result<String, BackfillError> {
    let pool = airflow_db::pool()
        .await
        .ok_or_else(|| BackfillError::Internal("database unavailable".to_string()))?;
    let dag = load_dag(pool, &body.dag_id).await?;
    model_allowed_run_types(&dag, &body.dag_id)?;
    let mut plan = prepare_plan(&dag, body, true).await?;
    if !plan.periodic {
        return Err(non_periodic(body));
    }
    let mut tx = pool.begin().await.map_err(internal)?;
    // Serialize active-backfill checks per Dag without locking the dag row the scheduler reads.
    sqlx::query_scalar::<_, i32>(
        "select 1 from (select pg_advisory_xact_lock(hashtextextended($1, 0))) locked",
    )
    .bind(format!("airflow-backfill:{}", body.dag_id))
    .fetch_one(&mut *tx)
    .await
    .map_err(internal)?;
    let active: i64 = sqlx::query_scalar(
        "select count(*) from backfill where dag_id = $1 and completed_at is null",
    )
    .bind(&body.dag_id)
    .fetch_one(&mut *tx)
    .await
    .map_err(internal)?;
    if active > 0 {
        return Err(BackfillError::Conflict(format!(
            "There is already a running backfill for dag {}",
            body.dag_id
        )));
    }
    validate(&dag, body)?;
    compute_infos(&mut plan, body)?;
    if plan.infos.is_empty() {
        return Err(BackfillError::Unprocessable(format!(
            "No runs to create for Dag {} in the range [{}, {}]",
            body.dag_id,
            python_str(&body.from_date),
            python_str(&body.to_date)
        )));
    }
    let run_on_latest = resolve_run_on_latest_version(body, &dag);
    let now = Utc::now();

    // Decide every reprocess-of-existing-run target before writing the backfill row. Shapes the
    // shared clear engine does not reproduce exactly stay on the reference proxy.
    let mut actions: Vec<Option<NonPartitionedAction>> = Vec::with_capacity(plan.infos.len());
    if !plan.partitioned {
        for info in &plan.infos {
            let logical_date = info.logical_date.ok_or_else(|| {
                BackfillError::Internal(
                    "Expected all Dag run infos to have logical date and no partition key.".into(),
                )
            })?;
            if info.partition_key.is_some() {
                return Err(BackfillError::Internal(
                    "Expected all Dag run infos to have logical date and no partition key.".into(),
                ));
            }
            let existing = latest_run(&mut tx, &body.dag_id, Some(logical_date), None)
                .await
                .map_err(internal)?;
            let action = if let Some(existing) = existing {
                if let Some(reason) =
                    no_create_reason(existing.state.as_deref(), body.reprocess_behavior)
                {
                    NonPartitionedAction::Skip(reason)
                } else {
                    let locked: Vec<i32> = sqlx::query_scalar(
                        "select id from dag_run where dag_id = $1 and logical_date = $2 for update skip locked",
                    )
                    .bind(&body.dag_id)
                    .bind(logical_date)
                    .fetch_all(&mut *tx)
                    .await
                    .map_err(internal)?;
                    if locked.is_empty() {
                        NonPartitionedAction::Skip("in flight")
                    } else {
                        let prep = airflow_dags::prepare_backfill_reprocess(
                            &mut tx,
                            &body.dag_id,
                            &existing.run_id,
                            run_on_latest,
                        )
                        .await
                        .map_err(internal)?;
                        match prep {
                            Some(prep) => NonPartitionedAction::Clear { existing, prep },
                            None => {
                                tx.rollback().await.map_err(internal)?;
                                return Err(BackfillError::Unsupported);
                            }
                        }
                    }
                }
            } else {
                NonPartitionedAction::New
            };
            actions.push(Some(action));
        }
    }

    let backfill_conf = body.dag_run_conf.clone().unwrap_or(Value::Null);
    let backfill_id: i32 = sqlx::query_scalar(
        r#"
        insert into backfill (
            dag_id, from_date, to_date, dag_run_conf, is_paused, reprocess_behavior,
            max_active_runs, created_at, completed_at, updated_at, triggering_user_name
        ) values ($1, $2, $3, $4, false, $5, $6, $7, null, $7, $8)
        returning id
        "#,
    )
    .bind(&body.dag_id)
    .bind(body.from_date)
    .bind(body.to_date)
    .bind(sqlx::types::Json(backfill_conf))
    .bind(body.reprocess_behavior.as_str())
    .bind(body.max_active_runs)
    .bind(now)
    .bind(user_name)
    .fetch_one(&mut *tx)
    .await
    .map_err(internal)?;

    let bundle_version = if dag_object(&dag)?
        .get("disable_bundle_versioning")
        .and_then(Value::as_bool)
        .unwrap_or(false)
    {
        None
    } else {
        dag.bundle_version.clone()
    };
    let run_conf = body.dag_run_conf.clone().unwrap_or_else(|| json!({}));
    let mut run_ids = plan.run_ids.clone();
    if plan.partitioned && matches!(plan.source, TimetableSource::Builtin(_)) {
        run_ids = plan.infos.iter().map(partition_run_id).collect();
    } else if plan.partitioned && run_ids.len() != plan.infos.len() {
        return Err(BackfillError::Internal(
            "timetable child returned the wrong number of run ids".into(),
        ));
    }

    for (index, info) in plan.infos.iter().enumerate() {
        let sort_ordinal = index as i32 + 1;
        if plan.partitioned {
            let existing = latest_run(&mut tx, &body.dag_id, None, info.partition_date)
                .await
                .map_err(internal)?;
            if let Some(existing) = &existing
                && let Some(reason) =
                    no_create_reason(existing.state.as_deref(), body.reprocess_behavior)
            {
                insert_association(&mut tx, backfill_id, None, info, sort_ordinal, Some(reason))
                    .await
                    .map_err(internal)?;
                continue;
            }
            if info.partition_key.as_deref().is_none_or(str::is_empty) {
                return Err(BackfillError::Internal(
                    "Expected all Dag run infos to have partition key and no logical date.".into(),
                ));
            }
            let run_id = run_ids
                .get(index)
                .cloned()
                .ok_or_else(|| BackfillError::Internal("missing partition run id".into()))?;
            let run_pk = insert_run(
                &mut tx,
                RunInsert {
                    dag_id: &body.dag_id,
                    run_id: &run_id,
                    logical_date: info.logical_date,
                    partition_key: info.partition_key.as_deref(),
                    partition_date: info.partition_date,
                    run_after: info.run_after,
                    data_interval_start: info.logical_date.and(info.data_interval_start),
                    data_interval_end: info.logical_date.and(info.data_interval_end),
                    conf: run_conf.clone(),
                    triggering_user_name: user_name,
                    backfill_id,
                    dag_version_id: &dag.dag_version_id,
                    bundle_version: bundle_version.as_deref(),
                    now,
                },
            )
            .await
            .map_err(internal)?;
            airflow_dags::deadlines::create_for_run(
                &mut tx,
                &body.dag_id,
                run_pk,
                &dag.dag_version_id,
            )
            .await
            .map_err(internal)?;
            airflow_dags::dags_write::create_task_instances(
                &mut tx,
                &body.dag_id,
                &run_id,
                &dag.dag_version_id,
                &dag.data,
                None,
                &carrier(),
            )
            .await
            .map_err(create_task_instances_error)?;
            insert_association(&mut tx, backfill_id, Some(run_pk), info, sort_ordinal, None)
                .await
                .map_err(internal)?;
            continue;
        }

        let logical_date = info.logical_date.ok_or_else(|| {
            BackfillError::Internal(
                "Expected all Dag run infos to have logical date and no partition key.".into(),
            )
        })?;
        match actions[index].take().expect("preflight action") {
            NonPartitionedAction::Skip(reason) => {
                insert_association(&mut tx, backfill_id, None, info, sort_ordinal, Some(reason))
                    .await
                    .map_err(internal)?;
            }
            NonPartitionedAction::Clear { existing, prep } => {
                airflow_dags::apply_backfill_reprocess(&mut tx, &body.dag_id, &prep, now)
                    .await
                    .map_err(clear_error)?;
                // `_handle_clear_run` sets the backfill id on the cleared run(s).
                sqlx::query(
                    r#"
                    update dag_run
                       set backfill_id = $2,
                           run_type = 'backfill',
                           triggered_by = 'BACKFILL',
                           conf = case when $3::jsonb is null then conf else $3::jsonb end,
                           updated_at = $4
                     where dag_id = $1 and logical_date = $5
                    "#,
                )
                .bind(&body.dag_id)
                .bind(backfill_id)
                .bind(body.dag_run_conf.clone().map(sqlx::types::Json))
                .bind(now)
                .bind(logical_date)
                .execute(&mut *tx)
                .await
                .map_err(internal)?;
                insert_association(
                    &mut tx,
                    backfill_id,
                    Some(existing.id),
                    info,
                    sort_ordinal,
                    None,
                )
                .await
                .map_err(internal)?;
            }
            NonPartitionedAction::New => {
                let run_id = run_id(info);
                let new_carrier = carrier();
                sqlx::query("SAVEPOINT backfill_run")
                    .execute(&mut *tx)
                    .await
                    .map_err(internal)?;
                let created: Result<i32, sqlx::Error> = async {
                    let run_pk = insert_run(
                        &mut tx,
                        RunInsert {
                            dag_id: &body.dag_id,
                            run_id: &run_id,
                            logical_date: Some(logical_date),
                            partition_key: None,
                            partition_date: None,
                            run_after: info.run_after,
                            data_interval_start: info.data_interval_start,
                            data_interval_end: info.data_interval_end,
                            conf: run_conf.clone(),
                            triggering_user_name: user_name,
                            backfill_id,
                            dag_version_id: &dag.dag_version_id,
                            bundle_version: bundle_version.as_deref(),
                            now,
                        },
                    )
                    .await?;
                    airflow_dags::deadlines::create_for_run(
                        &mut tx,
                        &body.dag_id,
                        run_pk,
                        &dag.dag_version_id,
                    )
                    .await?;
                    airflow_dags::dags_write::create_task_instances(
                        &mut tx,
                        &body.dag_id,
                        &run_id,
                        &dag.dag_version_id,
                        &dag.data,
                        // 3.4.1's task_filter skips the start/end date check for BACKFILL_JOB runs.
                        None,
                        &new_carrier,
                    )
                    .await
                    .map_err(|err| match err {
                        airflow_dags::CreateTaskInstancesError::Database(err) => err,
                        airflow_dags::CreateTaskInstancesError::ExecutorConfig(err) => {
                            sqlx::Error::Protocol(err.to_string())
                        }
                        airflow_dags::CreateTaskInstancesError::Hook(message) => {
                            sqlx::Error::Protocol(message)
                        }
                    })?;
                    Ok(run_pk)
                }
                .await;
                match created {
                    Ok(run_pk) => {
                        sqlx::query("RELEASE SAVEPOINT backfill_run")
                            .execute(&mut *tx)
                            .await
                            .map_err(internal)?;
                        insert_association(
                            &mut tx,
                            backfill_id,
                            Some(run_pk),
                            info,
                            sort_ordinal,
                            None,
                        )
                        .await
                        .map_err(internal)?;
                    }
                    Err(err) if is_unique_violation(&err) => {
                        sqlx::query("ROLLBACK TO SAVEPOINT backfill_run")
                            .execute(&mut *tx)
                            .await
                            .map_err(internal)?;
                        sqlx::query("RELEASE SAVEPOINT backfill_run")
                            .execute(&mut *tx)
                            .await
                            .map_err(internal)?;
                        insert_association(
                            &mut tx,
                            backfill_id,
                            None,
                            info,
                            sort_ordinal,
                            Some("in flight"),
                        )
                        .await
                        .map_err(internal)?;
                    }
                    Err(err) => return Err(internal(err)),
                }
            }
        }
    }
    if body.drain_dag {
        sqlx::query("update dag set is_paused = false, is_draining = true where dag_id = $1")
            .bind(&body.dag_id)
            .execute(&mut *tx)
            .await
            .map_err(internal)?;
    }
    tx.commit().await.map_err(internal)?;
    let row = backfill_row(pool, backfill_id)
        .await
        .map_err(internal)?
        .ok_or_else(|| BackfillError::Internal("the backfill row vanished".to_string()))?;
    Ok(serde_json::to_string(&row).expect("Backfill always serialises"))
}

#[derive(Serialize)]
struct DryRunRow {
    logical_date: Option<String>,
    partition_key: Option<String>,
    partition_date: Option<String>,
}

#[derive(Serialize)]
struct DryRunCollection {
    backfills: Vec<DryRunRow>,
    total_entries: i64,
}

/// `POST /backfills/dry_run` (`routes/public/backfills.py:378-405`): the same filter, no writes.
pub async fn dry_run(body: &CreateBody) -> Result<String, BackfillError> {
    dry_run_inner(body).await.map_err(|error| match error {
        BackfillError::LockUnavailable => lock_unavailable("dry-run"),
        error => error,
    })
}

async fn dry_run_inner(body: &CreateBody) -> Result<String, BackfillError> {
    let pool = airflow_db::pool()
        .await
        .ok_or_else(|| BackfillError::Internal("database unavailable".to_string()))?;
    let dag = match load_dag(pool, &body.dag_id).await {
        Ok(dag) => dag,
        Err(BackfillError::NotFound(detail)) => {
            return Err(BackfillError::NotFound(detail.replacen(
                "Could not find dag",
                "Could not find Dag",
                1,
            )));
        }
        Err(err) => return Err(err),
    };
    let mut plan = prepare_plan(&dag, body, false).await?;
    if !plan.periodic {
        return Err(non_periodic(body));
    }
    serialized_allowed_run_types(&dag, &body.dag_id)?;
    validate(&dag, body)?;
    compute_infos(&mut plan, body)?;
    let mut tx = pool.begin().await.map_err(internal)?;
    let mut rows = Vec::new();
    for info in &plan.infos {
        let existing = latest_run(
            &mut tx,
            &body.dag_id,
            info.logical_date,
            info.partition_date,
        )
        .await
        .map_err(internal)?;
        if let Some(existing) = existing
            && no_create_reason(existing.state.as_deref(), body.reprocess_behavior).is_some()
        {
            continue;
        }
        rows.push(DryRunRow {
            logical_date: info.logical_date.map(|date| python_iso_z(&date)),
            partition_key: info.partition_key.clone(),
            partition_date: info.partition_date.map(|date| python_iso_z(&date)),
        });
    }
    tx.rollback().await.map_err(internal)?;
    let total = rows.len() as i64;
    Ok(serde_json::to_string(&DryRunCollection {
        backfills: rows,
        total_entries: total,
    })
    .expect("the dry run always serialises"))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_supported_body_is_the_common_create() {
        let body = parse_create_body(
            br#"{"dag_id":"d","from_date":"2026-11-01T00:00:00Z","to_date":"2026-11-04T00:00:00Z"}"#,
        )
        .expect("default body");
        assert_eq!(body.max_active_runs, 10);
        assert!(!body.run_backwards);
        assert_eq!(body.reprocess_behavior, ReprocessBehavior::None);
    }

    #[test]
    fn profile_fields_parse() {
        let body = parse_create_body(
            br#"{"dag_id":"d","from_date":"2026-11-01T00:00:00Z","to_date":"2026-11-04T00:00:00Z","reprocess_behavior":"failed","dag_run_conf":{"x":1},"drain_dag":true,"run_on_latest_version":false}"#,
        )
        .expect("valid body");
        assert_eq!(body.reprocess_behavior, ReprocessBehavior::Failed);
        assert_eq!(body.dag_run_conf, Some(json!({"x": 1})));
        assert!(body.drain_dag);
        assert_eq!(body.run_on_latest_version, Some(false));
    }

    #[test]
    fn bad_shapes_use_the_pydantic_envelope() {
        let error = parse_create_body(b"{}").expect_err("missing fields");
        let body: Value = serde_json::from_str(&error.body()).expect("json");
        let detail = body["detail"].as_array().expect("detail array");
        assert_eq!(detail.len(), 3);
        assert_eq!(detail[0]["loc"], json!(["body", "dag_id"]));
    }

    #[test]
    fn jsonschema_validation_handles_missing_and_present_bounds() {
        assert!(jsonschema_validate(&json!(1), &json!({})).is_ok());
        assert!(
            jsonschema_validate(
                &json!(200),
                &json!({
                    "type": "integer",
                    "minimum": 0,
                    "maximum": 128
                })
            )
            .is_err()
        );
    }

    #[test]
    fn reserved_conf_keys_are_value_errors() {
        let error = parse_create_body(
            br#"{"dag_id":"d","from_date":"2026-11-01T00:00:00Z","to_date":"2026-11-04T00:00:00Z","dag_run_conf":{"a":[{"__type":"x"}]}}"#,
        )
        .expect_err("reserved key");
        assert_eq!(error.status(), 422);
        assert!(error.body().contains("dag_run_conf.a[0]"));
    }

    #[test]
    fn asset_schedules_recurse_into_their_inner_timetable() {
        let custom = json!({
            "__type": "airflow.timetables.assets.AssetOrTimeSchedule",
            "__var": {
                "timetable": {
                    "__type": "example_dags.WorkdayTimetable",
                    "__var": {}
                },
                "assets": []
            }
        });
        assert!(!is_builtin_timetable_type(&custom));
        let builtin = json!({
            "__type": "airflow.sdk.definitions.timetables.assets.AssetAndTimeSchedule",
            "__var": {
                "timetable": {
                    "__type": "airflow.sdk.definitions.timetables.trigger.CronTriggerTimetable",
                    "__var": {
                        "expression": "0 0 * * *",
                        "timezone": "UTC",
                        "interval": 0.0,
                        "run_immediately": false
                    }
                },
                "assets": []
            }
        });
        assert!(is_builtin_timetable_type(&builtin));
    }

    #[test]
    fn missing_backfill_child_is_unsupported_for_proxying() {
        assert!(matches!(
            timetable_child_command(None),
            Err(BackfillError::Unsupported)
        ));
        assert!(matches!(
            timetable_child_command(Some("  ".into())),
            Err(BackfillError::Unsupported)
        ));
        assert_eq!(
            timetable_child_command(Some("python child.py".into())).expect("configured"),
            "python child.py"
        );
    }

    #[test]
    fn lock_unavailable_bodies_match_the_reference() {
        for action in ["creation", "dry-run"] {
            let error = lock_unavailable(action);
            assert_eq!(error.status(), 503);
            assert_eq!(
                error.body(),
                format!(
                    r#"{{"detail":"Backfill {action} could not acquire a database lock because another transaction holds it. Retry the request."}}"#
                )
            );
        }
    }

    #[test]
    fn run_ids_are_the_backfill_prefix_over_run_after() {
        let info = airflow_timetable::RunInfo {
            logical_date: Some("2026-11-04T00:00:00Z".parse().expect("date")),
            data_interval_start: Some("2026-11-04T00:00:00Z".parse().expect("date")),
            data_interval_end: Some("2026-11-04T00:00:00Z".parse().expect("date")),
            run_after: "2026-11-04T00:00:00Z".parse().expect("date"),
            partition_key: None,
            partition_date: None,
        };
        assert_eq!(run_id(&info), "backfill__2026-11-04T00:00:00+00:00");
    }
}
