//! `GET /api/v2/dags/{dag_id}/dagVersions/diff`: the observed-state diff between two stored
//! serialized Dag payloads.
//!
//! Source: `serialization/dag_version_diff.py` (the engine) and `models/dag_version.py:266-411`
//! (the version lookup, the deadline-alert resolution and the provenance mapping). The redacted
//! path, the `max_changes` bound and the change records follow diff schema v1.
//!
//! Shapes this port leaves to the proxy, named in `docs/DECISIONS.md`: serializer `__version` 1
//! (its conversion builds timetables) and `client_defaults` (the legacy v3 fold).
//! Deadline references stored as alert UUIDs are resolved through `deadline_alert`.

use std::collections::{BTreeMap, BTreeSet, HashMap};

use serde::Serialize;
use serde_json::{Map, Value, json};
use sha2::{Digest, Sha256};
use sqlx::{PgPool, Row};

const DIFF_SCHEMA_VERSION: i64 = 1;
pub const DEFAULT_MAX_CHANGES: i64 = 500;
const MAX_ALLOWED_CHANGES: i64 = 5000;

/// The engine's failures, before the route maps them onto the API's statuses.
#[derive(Debug)]
pub enum DiffError {
    NotFound(String),
    BadRequest(String),
    /// A stored shape outside the native engine: the route proxies it to the original API.
    Unsupported,
    Internal(String),
}

#[derive(Debug, Serialize)]
struct SerializerVersions {
    base: Option<i64>,
    target: Option<i64>,
}

#[derive(Debug, Serialize)]
struct DiffResponse {
    diff_schema_version: i64,
    base_version_number: i32,
    target_version_number: i32,
    serializer_versions: SerializerVersions,
    mode: &'static str,
    unavailable_reason: Option<String>,
    values_status: &'static str,
    truncated: bool,
    total_changes: i64,
    changes: Vec<Change>,
}

#[derive(Debug, Serialize)]
struct Change {
    path: String,
    operation: &'static str,
    category: &'static str,
    impact: &'static str,
    occurrence_count: i64,
    #[serde(skip_serializing_if = "Option::is_none")]
    before_digest: Option<Option<String>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    after_digest: Option<Option<String>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    before_value: Option<Value>,
    #[serde(skip_serializing_if = "Option::is_none")]
    after_value: Option<Value>,
}

/// One side of a change: absent (skip the key) or a stored `null` (emit `null`).
#[derive(Clone)]
enum Side {
    Missing,
    Value(Value),
}

impl Side {
    fn as_option(&self) -> Option<&Value> {
        match self {
            Side::Value(value) => Some(value),
            Side::Missing => None,
        }
    }
}

fn side_field(side: &Side) -> Option<Value> {
    side.as_option().cloned()
}

fn digest_field(side: &Side) -> Option<Option<String>> {
    Some(side.as_option().map(digest))
}

/// One version's row: what the diff needs from `dag_version` and its `serialized_dag`.
struct StoredVersion {
    version_number: i32,
    bundle_name: Option<String>,
    bundle_version: Option<String>,
    version_data: Option<Value>,
    /// `None` when the version has no serialized row; `Err` when a compressed payload cannot be
    /// decoded (corrupt, NUL-bearing or over the size cap).
    data: Result<Option<Value>, ()>,
    /// The `deadline_alert` rows of this version's serialized payload.
    alerts: Vec<StoredAlert>,
    serialized_id: Option<String>,
}

#[derive(Clone)]
struct StoredAlert {
    id: String,
    name: Option<String>,
    reference: Value,
    interval: Value,
    callback: Value,
}

pub async fn diff(
    dag_id: &str,
    base_version_number: i32,
    target_version_number: i32,
    max_changes: i64,
    include_values: bool,
) -> Result<String, DiffError> {
    if !(1..=MAX_ALLOWED_CHANGES).contains(&max_changes) {
        return Err(DiffError::BadRequest(if max_changes < 1 {
            "max_changes must be a positive integer".to_string()
        } else {
            format!("max_changes must not exceed {MAX_ALLOWED_CHANGES}")
        }));
    }
    let pool = airflow_db::pool()
        .await
        .ok_or_else(|| DiffError::Internal("database unavailable".to_string()))?;
    let stored = load_versions(pool, dag_id, &[base_version_number, target_version_number])
        .await
        .map_err(|err| DiffError::Internal(err.to_string()))?;
    let base = stored
        .iter()
        .find(|version| version.version_number == base_version_number)
        .ok_or_else(|| missing_version(dag_id, base_version_number))?;
    let target = stored
        .iter()
        .find(|version| version.version_number == target_version_number)
        .ok_or_else(|| missing_version(dag_id, target_version_number))?;
    if base.data.is_err() || target.data.is_err() {
        return Err(DiffError::Unsupported);
    }
    let base_raw = base.data.as_ref().ok().and_then(|data| data.as_ref());
    let target_raw = target.data.as_ref().ok().and_then(|data| data.as_ref());
    let base_resolved = resolve_deadlines(base_raw, &base.alerts);
    let target_resolved = resolve_deadlines(target_raw, &target.alerts);
    if base_resolved.is_err() || target_resolved.is_err() {
        return Ok(unavailable_body(
            base_raw,
            target_raw,
            base_version_number,
            target_version_number,
            "deadline_alert_missing",
        ));
    }
    let base_data = base_resolved.ok().flatten();
    let target_data = target_resolved.ok().flatten();
    let base_data = base_data.as_ref();
    let target_data = target_data.as_ref();
    let response = build_diff(
        base_data,
        target_data,
        base,
        target,
        base_version_number,
        target_version_number,
        max_changes,
        include_values,
    );
    match response {
        Ok(response) => {
            serde_json::to_string(&response).map_err(|err| DiffError::Internal(err.to_string()))
        }
        Err(CanonError::Unsupported) => Err(DiffError::Unsupported),
        Err(CanonError::Invalid) => Ok(unavailable_body(
            base_data,
            target_data,
            base_version_number,
            target_version_number,
            "serialized_dag_canonicalization_failed",
        )),
    }
}

/// Whether the stored shapes of these two versions are ones the native engine does not fold.
/// The route uses this to send the request to the original API before answering.
pub async fn unavailable_native(
    dag_id: &str,
    base_version_number: i32,
    target_version_number: i32,
) -> bool {
    let Some(pool) = airflow_db::pool().await else {
        return false;
    };
    let Ok(stored) =
        load_versions(pool, dag_id, &[base_version_number, target_version_number]).await
    else {
        return false;
    };
    stored.iter().any(|version| {
        matches!(version.data, Err(()))
            || version
                .data
                .as_ref()
                .ok()
                .and_then(|data| data.as_ref())
                .is_some_and(unsupported_shape)
    })
}

fn missing_version(dag_id: &str, version_number: i32) -> DiffError {
    DiffError::NotFound(format!(
        "The DagVersion with dag_id: `{dag_id}` and version_number: `{version_number}` was not found"
    ))
}

async fn load_versions(
    pool: &PgPool,
    dag_id: &str,
    numbers: &[i32],
) -> Result<Vec<StoredVersion>, sqlx::Error> {
    let rows = sqlx::query(
        r#"
        select v.version_number, v.bundle_name, v.bundle_version, v.version_data,
               s.id::text as serialized_id,
               s.id is not null as has_serialized,
               s.data as data, s.data_compressed as data_compressed
        from dag_version v
        left join serialized_dag s on s.dag_version_id = v.id
        where v.dag_id = $1 and v.version_number = any($2)
        "#,
    )
    .bind(dag_id)
    .bind(numbers)
    .fetch_all(pool)
    .await?;
    let mut versions = Vec::with_capacity(rows.len());
    for row in &rows {
        let has_serialized: bool = row.try_get("has_serialized")?;
        // Airflow stores JSON null (not SQL NULL) in `data` for a compressed row.
        let data: Option<sqlx::types::Json<Value>> = row
            .try_get::<Option<sqlx::types::Json<Value>>, _>("data")?
            .filter(|data| !data.0.is_null());
        let compressed: Option<Vec<u8>> = row.try_get("data_compressed")?;
        let version_data: Option<sqlx::types::Json<Value>> = row.try_get("version_data")?;
        let data = if !has_serialized {
            Ok(None)
        } else if let Some(data) = data {
            Ok(Some(data.0))
        } else if let Some(blob) = compressed {
            airflow_db::decode_compressed_payload(&blob)
                .map(Some)
                .map_err(|_| ())
        } else {
            Ok(None)
        };
        versions.push(StoredVersion {
            version_number: row.try_get("version_number")?,
            bundle_name: row.try_get("bundle_name")?,
            bundle_version: row.try_get("bundle_version")?,
            version_data: version_data.map(|data| data.0),
            data,
            alerts: Vec::new(),
            serialized_id: row.try_get("serialized_id")?,
        });
    }
    let serialized_ids: Vec<String> = rows
        .iter()
        .filter_map(|row| {
            row.try_get::<Option<String>, _>("serialized_id")
                .ok()
                .flatten()
        })
        .collect();
    if !serialized_ids.is_empty() {
        let alerts = sqlx::query(
            r#"
            select serialized_dag_id::text as serialized_id, id::text as id, name,
                   reference::text as reference, interval::text as interval,
                   callback_def::text as callback_def
              from deadline_alert
             where serialized_dag_id = any($1::uuid[])
            "#,
        )
        .bind(&serialized_ids)
        .fetch_all(pool)
        .await?;
        let parse = |text: Option<String>| {
            text.and_then(|text| serde_json::from_str(&text).ok())
                .unwrap_or(Value::Null)
        };
        for row in &alerts {
            let serialized: String = row.try_get("serialized_id")?;
            let alert = StoredAlert {
                id: row.try_get("id")?,
                name: row.try_get("name")?,
                reference: parse(row.try_get("reference")?),
                interval: parse(row.try_get("interval")?),
                callback: parse(row.try_get("callback_def")?),
            };
            for version in versions.iter_mut() {
                if version.serialized_id.as_deref() == Some(serialized.as_str()) {
                    version.alerts.push(alert.clone());
                }
            }
        }
    }
    Ok(versions)
}

/// `_get_serialized_diff_data`: the stored deadline UUIDs are replaced by their alert definitions.
fn resolve_deadlines(data: Option<&Value>, alerts: &[StoredAlert]) -> Result<Option<Value>, ()> {
    let Some(data) = data else {
        return Ok(None);
    };
    let Some(items) = data.pointer("/dag/deadline").and_then(Value::as_array) else {
        return Ok(Some(data.clone()));
    };
    if !items.iter().any(Value::is_string) {
        return Ok(Some(data.clone()));
    }
    let mut data = data.clone();
    let mut resolved = Vec::with_capacity(items.len());
    for item in items {
        let Some(id) = item.as_str() else {
            resolved.push(item.clone());
            continue;
        };
        let alert = alerts.iter().find(|alert| alert.id == id).ok_or(())?;
        let mut definition = Map::new();
        definition.insert(
            "name".into(),
            alert.name.clone().map_or(Value::Null, Value::String),
        );
        definition.insert("reference".into(), alert.reference.clone());
        definition.insert("interval".into(), alert.interval.clone());
        definition.insert("callback".into(), alert.callback.clone());
        resolved.push(Value::Object(definition));
    }
    if let Some(deadline) = data.pointer_mut("/dag/deadline") {
        *deadline = Value::Array(resolved);
    }
    Ok(Some(data))
}

fn unsupported_shape(data: &Value) -> bool {
    if data.get("__version").and_then(Value::as_i64) == Some(1) {
        return true;
    }
    if data
        .get("client_defaults")
        .is_some_and(|defaults| !defaults.is_null())
    {
        return true;
    }
    false
}

fn unavailable_body(
    base_data: Option<&Value>,
    target_data: Option<&Value>,
    base_version_number: i32,
    target_version_number: i32,
    reason: &str,
) -> String {
    let response = DiffResponse {
        diff_schema_version: DIFF_SCHEMA_VERSION,
        base_version_number,
        target_version_number,
        serializer_versions: SerializerVersions {
            base: schema_version(base_data),
            target: schema_version(target_data),
        },
        mode: "unavailable",
        unavailable_reason: Some(reason.to_string()),
        values_status: "unavailable",
        truncated: false,
        total_changes: 0,
        changes: Vec::new(),
    };
    serde_json::to_string(&response).expect("a diff response always serialises")
}

#[expect(
    clippy::too_many_arguments,
    reason = "the reference's diff result carries each of these"
)]
fn build_diff(
    base_data: Option<&Value>,
    target_data: Option<&Value>,
    base: &StoredVersion,
    target: &StoredVersion,
    base_version_number: i32,
    target_version_number: i32,
    max_changes: i64,
    include_values: bool,
) -> Result<DiffResponse, CanonError> {
    let base_schema_version = schema_version(base_data);
    let target_schema_version = schema_version(target_data);
    let result = |mode: &'static str,
                  reason: Option<String>,
                  changes: Vec<Change>,
                  truncated: bool|
     -> DiffResponse {
        DiffResponse {
            diff_schema_version: DIFF_SCHEMA_VERSION,
            base_version_number,
            target_version_number,
            serializer_versions: SerializerVersions {
                base: base_schema_version,
                target: target_schema_version,
            },
            mode,
            unavailable_reason: reason,
            values_status: "unavailable",
            truncated,
            total_changes: 0,
            changes,
        }
    };

    let (Some(base_data), Some(target_data)) = (base_data, target_data) else {
        return Ok(result(
            "unavailable",
            Some("serialized_dag_missing".to_string()),
            Vec::new(),
            false,
        ));
    };
    if base_schema_version.is_none() || target_schema_version.is_none() {
        return Ok(result(
            "unavailable",
            Some("serialized_dag_schema_version_missing".to_string()),
            Vec::new(),
            false,
        ));
    }
    let unsupported = [base_schema_version, target_schema_version]
        .into_iter()
        .flatten()
        .find(|version| !matches!(version, 1..=3));
    if let Some(version) = unsupported {
        return Ok(result(
            "unavailable",
            Some(format!(
                "unsupported_serialized_dag_schema_version:{version}"
            )),
            Vec::new(),
            false,
        ));
    }

    let mut base_document = canonicalize_payload(base_data)?;
    let mut target_document = canonicalize_payload(target_data)?;
    let provenance = |version: &StoredVersion| {
        let mut map = Map::new();
        map.insert("bundle_name".into(), option_value(&version.bundle_name));
        map.insert(
            "bundle_version".into(),
            option_value(&version.bundle_version),
        );
        map.insert(
            "version_data".into(),
            version.version_data.clone().unwrap_or(Value::Null),
        );
        canonicalize_value(&Value::Object(map), &["provenance".to_string()])
    };
    base_document.insert("provenance".into(), provenance(base)?);
    target_document.insert("provenance".into(), provenance(target)?);

    let mut collector = Collector::new(max_changes, include_values);
    let mut path = Vec::new();
    collect_changes(
        Some(&Value::Object(base_document)),
        Some(&Value::Object(target_document)),
        &mut path,
        &mut collector,
    );
    let total_changes = collector
        .changes
        .iter()
        .map(|change| change.occurrence_count)
        .sum();
    Ok(DiffResponse {
        diff_schema_version: DIFF_SCHEMA_VERSION,
        base_version_number,
        target_version_number,
        serializer_versions: SerializerVersions {
            base: base_schema_version,
            target: target_schema_version,
        },
        mode: "observed_state",
        unavailable_reason: None,
        values_status: if include_values {
            "available"
        } else {
            "unavailable"
        },
        truncated: collector.truncated,
        total_changes,
        changes: collector.changes,
    })
}

fn option_value(value: &Option<String>) -> Value {
    value.clone().map_or(Value::Null, Value::String)
}

fn schema_version(data: Option<&Value>) -> Option<i64> {
    data?.get("__version")?.as_i64()
}

fn truthy(value: &Value) -> bool {
    match value {
        Value::Null => false,
        Value::Bool(value) => *value,
        Value::Number(number) => number.as_f64().is_some_and(|number| number != 0.0),
        Value::String(text) => !text.is_empty(),
        Value::Array(items) => !items.is_empty(),
        Value::Object(map) => !map.is_empty(),
    }
}

#[derive(Debug, PartialEq)]
enum CanonError {
    /// A shape this port delegates to the proxy.
    Unsupported,
    /// A payload the reference also refuses: `serialized_dag_canonicalization_failed`.
    Invalid,
}

// ---------------------------------------------------------------------------------------------
// Canonicalization (`dag_version_diff.py:309-480, 573-940`).
// ---------------------------------------------------------------------------------------------

fn canonicalize_payload(data: &Value) -> Result<Map<String, Value>, CanonError> {
    let Value::Object(payload) = data else {
        return Err(CanonError::Invalid);
    };
    let version = payload
        .get("__version")
        .and_then(Value::as_i64)
        .ok_or(CanonError::Invalid)?;
    if version == 1 {
        return Err(CanonError::Unsupported);
    }
    let mut payload = payload.clone();
    let Some(Value::Object(mut dag)) = payload.remove("dag") else {
        return Err(CanonError::Invalid);
    };

    // `get_schema_defaults("dag")`, then the stored fields win; callback flags are presence-based.
    for (key, value) in dag_defaults() {
        dag.entry(key).or_insert(value);
    }
    for field in ["has_on_failure_callback", "has_on_success_callback"] {
        if dag.contains_key(field) {
            dag.insert(field.to_string(), Value::Bool(true));
        }
    }
    if let Some(params) = dag.get("params") {
        dag.insert("params".into(), normalize_params(params)?);
    }
    dag.entry("default_args".to_string())
        .or_insert_with(|| json!({"__type": "dict", "__var": {}}));
    for field in ["allowed_run_types", "deadline"] {
        dag.entry(field.to_string()).or_insert(Value::Null);
    }
    if dag
        .get("allowed_run_types")
        .and_then(Value::as_array)
        .is_some_and(Vec::is_empty)
    {
        dag.insert("allowed_run_types".into(), Value::Null);
    }

    if payload
        .get("client_defaults")
        .is_some_and(|defaults| !defaults.is_null())
    {
        return Err(CanonError::Unsupported);
    }
    payload.remove("client_defaults");
    apply_task_defaults(&mut dag)?;
    payload.insert("dag".into(), Value::Object(dag));
    payload.remove("__version");
    match canonicalize_value(&Value::Object(payload), &[])? {
        Value::Object(payload) => Ok(payload),
        _ => Err(CanonError::Invalid),
    }
}

fn dag_defaults() -> Vec<(String, Value)> {
    [
        ("fail_fast", json!(false)),
        ("has_on_failure_callback", json!(false)),
        ("has_on_success_callback", json!(false)),
        ("render_template_as_native_obj", json!(false)),
        // JSON null, not a default the payload drops.
        ("rerun_with_latest_version", Value::Null),
    ]
    .into_iter()
    .map(|(key, value)| (key.to_string(), value))
    .collect()
}

/// Fields that a mapped operator keeps in `partial_kwargs` instead of its outer payload
/// (`SerializedBaseOperator.get_serialized_fields() - SerializedMappedOperator.get_serialized_fields()`).
const PARTIAL_TASK_FIELDS: [&str; 47] = [
    "_logger_name",
    "_task_display_name",
    "allow_nested_operators",
    "depends_on_past",
    "do_xcom_push",
    "doc",
    "doc_json",
    "doc_md",
    "doc_rst",
    "doc_yaml",
    "email",
    "email_on_failure",
    "email_on_retry",
    "execution_timeout",
    "executor",
    "executor_config",
    "has_on_execute_callback",
    "has_on_failure_callback",
    "has_on_retry_callback",
    "has_on_skipped_callback",
    "has_on_success_callback",
    "ignore_first_depends_on_past",
    "inlets",
    "is_setup",
    "is_teardown",
    "map_index_template",
    "max_active_tis_per_dag",
    "max_active_tis_per_dagrun",
    "max_retry_delay",
    "multiple_outputs",
    "on_failure_fail_dagrun",
    "outlets",
    "owner",
    "pool",
    "pool_slots",
    "priority_weight",
    "queue",
    "render_template_as_native_obj",
    "resources",
    "retries",
    "retry_delay",
    "retry_exponential_backoff",
    "run_as_user",
    "trigger_rule",
    "wait_for_downstream",
    "wait_for_past_depends_before_skipping",
    "weight_rule",
];

pub(crate) fn partial_task_field(name: &str) -> bool {
    PARTIAL_TASK_FIELDS.contains(&name)
}

fn is_encoded_partial_value(value: &Value) -> bool {
    value.get("__type").is_some() && value.get("__var").is_some()
}

fn operator_defaults() -> Vec<(String, Value)> {
    [
        ("_is_sensor", json!(false)),
        ("allow_nested_operators", json!(true)),
        ("depends_on_past", json!(false)),
        ("do_xcom_push", json!(true)),
        ("downstream_task_ids", json!([])),
        ("email_on_failure", json!(true)),
        ("email_on_retry", json!(true)),
        ("has_on_execute_callback", json!(false)),
        ("has_on_failure_callback", json!(false)),
        ("has_on_retry_callback", json!(false)),
        ("has_on_skipped_callback", json!(false)),
        ("has_on_success_callback", json!(false)),
        ("ignore_first_depends_on_past", json!(false)),
        ("inlets", json!([])),
        ("is_setup", json!(false)),
        ("is_teardown", json!(false)),
        ("multiple_outputs", json!(false)),
        ("on_failure_fail_dagrun", json!(false)),
        ("outlets", json!([])),
        ("owner", json!("airflow")),
        ("pool", json!("default_pool")),
        ("pool_slots", json!(1)),
        ("priority_weight", json!(1)),
        ("queue", json!("default")),
        ("render_template_as_native_obj", Value::Null),
        ("retries", json!(0)),
        ("retry_delay", json!(300.0)),
        ("retry_exponential_backoff", json!(0)),
        ("returns_dag_result", json!(false)),
        ("start_from_trigger", json!(false)),
        ("start_trigger_args", Value::Null),
        ("task_type", json!("BaseOperator")),
        ("template_ext", json!([])),
        ("template_fields", json!([])),
        ("template_fields_renderers", json!({})),
        ("trigger_rule", json!("all_success")),
        ("ui_color", json!("#fff")),
        ("ui_fgcolor", json!("#000")),
        ("wait_for_downstream", json!(false)),
        ("wait_for_past_depends_before_skipping", json!(false)),
        ("weight_rule", json!("downstream")),
    ]
    .into_iter()
    .map(|(key, value)| (key.to_string(), value))
    .collect()
}

fn apply_task_defaults(dag: &mut Map<String, Value>) -> Result<(), CanonError> {
    let dag_dates: Vec<(String, Value)> = ["start_date", "end_date"]
        .into_iter()
        .map(|field| {
            (
                field.to_string(),
                dag.get(field).cloned().unwrap_or(Value::Null),
            )
        })
        .collect();
    let Some(tasks) = dag.get_mut("tasks") else {
        return Ok(());
    };
    let tasks = match tasks {
        Value::Array(tasks) => tasks,
        _ => return Err(CanonError::Invalid),
    };
    for task in tasks {
        let Value::Object(task) = task else {
            return Err(CanonError::Invalid);
        };
        let Some(Value::Object(stored)) = task.get("__var") else {
            return Err(CanonError::Invalid);
        };
        let is_mapped = stored.get("_is_mapped").is_some_and(truthy);
        let mut upgraded = upgrade_operator(stored);
        upgraded.insert("_is_mapped".into(), Value::Bool(is_mapped));
        let template_fields = match upgraded.get("template_fields") {
            None => Vec::new(),
            Some(Value::Array(fields)) => fields
                .iter()
                .filter_map(Value::as_str)
                .map(str::to_string)
                .collect(),
            Some(_) => return Err(CanonError::Invalid),
        };

        let mut task_data = Map::new();
        for (key, value) in operator_defaults() {
            if !is_mapped || !partial_task_field(&key) {
                task_data.insert(key, value);
            }
        }
        for (key, value) in upgraded.iter() {
            task_data.insert(key.clone(), value.clone());
        }
        if is_mapped {
            // `_build_mapped_task_data`/`_build_effective_partial_kwargs`
            // (`serialization/dag_version_diff.py:731-780`): stored partial values win, outer
            // partial fields move in, then the schema defaults fill the rest.
            let mut partial = Map::new();
            if let Some(stored_partial) = task_data.get("partial_kwargs").and_then(Value::as_object)
            {
                for (field, value) in stored_partial {
                    let value = if is_encoded_partial_value(value) {
                        value.clone()
                    } else {
                        encode_partial_field_value(field, value)
                    };
                    partial.insert(field.clone(), value);
                }
            }
            for field in PARTIAL_TASK_FIELDS {
                let Some(value) = task_data.remove(field) else {
                    continue;
                };
                let value = if template_fields.iter().any(|item| item == field) {
                    encode_json_value(&value)
                } else {
                    value
                };
                partial.entry(field.to_string()).or_insert(value);
            }
            for (field, value) in operator_defaults() {
                if partial_task_field(&field) {
                    let encoded = encode_partial_field_value(&field, &value);
                    partial.entry(field).or_insert(encoded);
                }
            }
            normalize_retry_backoff(&mut partial);
            task_data.insert("partial_kwargs".into(), Value::Object(partial));
        }
        if !(template_fields
            .iter()
            .any(|field| field == "retry_exponential_backoff")
            && upgraded.contains_key("retry_exponential_backoff"))
        {
            normalize_retry_backoff(&mut task_data);
        }
        for field in ["retry_delay", "execution_timeout", "max_retry_delay"] {
            let Some(value) = task_data.get(field).cloned() else {
                continue;
            };
            let encoded = if template_fields.iter().any(|item| item == field)
                && upgraded.contains_key(field)
            {
                encode_json_value(&value)
            } else {
                encode_partial_field_value(field, &value)
            };
            task_data.insert(field.to_string(), encoded);
        }
        for (field, dag_date) in &dag_dates {
            let encoded = match task_data.get(field) {
                None | Some(Value::Null) => encode_partial_field_value(field, dag_date),
                Some(value) if template_fields.iter().any(|item| item == field) => {
                    encode_json_value(value)
                }
                Some(value) => encode_partial_field_value(field, value),
            };
            task_data.insert(field.clone(), encoded);
        }
        if task_data.contains_key("params") && !template_fields.iter().any(|item| item == "params")
        {
            let params = task_data.get("params").cloned().unwrap_or(Value::Null);
            task_data.insert("params".into(), normalize_params(&params)?);
        }
        for field in [
            "downstream_task_ids",
            "upstream_task_ids",
            "downstream_group_ids",
            "upstream_group_ids",
        ] {
            if !task_data.contains_key(field) || template_fields.iter().any(|item| item == field) {
                continue;
            }
            let value = task_data.get(field).cloned().unwrap_or(Value::Null);
            task_data.insert(field.into(), sort_id_list(&value));
        }
        task.insert("__var".into(), Value::Object(task_data));
    }
    Ok(())
}

fn upgrade_operator(stored: &Map<String, Value>) -> Map<String, Value> {
    let mut upgraded = stored.clone();
    for callback in ["execute", "failure", "success", "retry", "skipped"] {
        let old_key = format!("on_{callback}_callback");
        if let Some(value) = upgraded.remove(&old_key) {
            upgraded.insert(format!("has_{old_key}"), Value::Bool(truthy(&value)));
        }
    }
    for (old, new) in [
        ("task_display_name", "_task_display_name"),
        ("_downstream_task_ids", "downstream_task_ids"),
        ("_task_type", "task_type"),
        ("_outlets", "outlets"),
        ("_inlets", "inlets"),
    ] {
        if let Some(value) = upgraded.remove(old) {
            upgraded.insert(new.to_string(), value);
        }
    }
    upgraded
}

fn normalize_retry_backoff(task_data: &mut Map<String, Value>) {
    let Some(value) = task_data.get("retry_exponential_backoff") else {
        return;
    };
    let normalized = match value {
        Value::Bool(true) => Some(2.0),
        Value::Bool(false) => Some(0.0),
        Value::Number(number) => number.as_f64(),
        Value::String(text) => text.parse::<f64>().ok(),
        _ => None,
    };
    if let Some(normalized) = normalized
        && let Some(number) = serde_json::Number::from_f64(normalized)
    {
        task_data.insert("retry_exponential_backoff".into(), Value::Number(number));
    }
}

fn encode_partial_field_value(field: &str, value: &Value) -> Value {
    if matches!(
        field,
        "retry_delay" | "execution_timeout" | "max_retry_delay"
    ) && !value.is_null()
    {
        return json!({"__type": "timedelta", "__var": value});
    }
    if field.ends_with("_date") && !value.is_null() && !value.is_string() {
        return json!({"__type": "datetime", "__var": value});
    }
    if field == "resources" {
        return value.clone();
    }
    encode_json_value(value)
}

fn encode_json_value(value: &Value) -> Value {
    match value {
        Value::Object(map) => {
            let mut var = Map::new();
            for (key, item) in map {
                var.insert(key.clone(), encode_json_value(item));
            }
            json!({"__type": "dict", "__var": var})
        }
        Value::Array(items) => Value::Array(items.iter().map(encode_json_value).collect()),
        other => other.clone(),
    }
}

fn sort_id_list(value: &Value) -> Value {
    let Value::Array(items) = value else {
        return value.clone();
    };
    if !items.iter().all(Value::is_string) {
        return value.clone();
    }
    let set: BTreeSet<&str> = items.iter().filter_map(Value::as_str).collect();
    Value::Array(
        set.into_iter()
            .map(|item| Value::String(item.into()))
            .collect(),
    )
}

/// `_normalize_params`: stored pairs (or a legacy mapping) to `[[name, {...}]]`, in stored order.
fn normalize_params(params: &Value) -> Result<Value, CanonError> {
    let pairs: Vec<(Value, Value)> = match params {
        Value::Object(map) => map
            .iter()
            .map(|(key, value)| (Value::String(key.clone()), value.clone()))
            .collect(),
        Value::Array(items) => {
            let mut pairs = Vec::with_capacity(items.len());
            for item in items {
                let Value::Array(pair) = item else {
                    return Ok(params.clone());
                };
                if pair.len() != 2 {
                    return Ok(params.clone());
                }
                pairs.push((pair[0].clone(), pair[1].clone()));
            }
            pairs
        }
        _ => return Ok(params.clone()),
    };

    let mut order: Vec<String> = Vec::new();
    let mut normalized: HashMap<String, Value> = HashMap::new();
    for (name, value) in pairs {
        let name = python_str(&name);
        let value = match &value {
            Value::Object(map) if map.contains_key("__class") => {
                let mut attribute = Map::new();
                attribute.insert(
                    "default".into(),
                    normalize_param_attribute(map.get("default").unwrap_or(&Value::Null)),
                );
                attribute.insert(
                    "description".into(),
                    normalize_param_attribute(map.get("description").unwrap_or(&Value::Null)),
                );
                let empty_schema = json!({});
                let schema = match map.get("schema") {
                    Some(value) if truthy(value) => value,
                    _ => &empty_schema,
                };
                attribute.insert("schema".into(), normalize_param_attribute(schema));
                attribute.insert(
                    "source".into(),
                    normalize_param_attribute(map.get("source").unwrap_or(&Value::Null)),
                );
                Value::Object(attribute)
            }
            other => json!({
                "default": encode_json_value(other),
                "description": Value::Null,
                "schema": encode_json_value(&json!({})),
                "source": Value::Null,
            }),
        };
        if normalized.insert(name.clone(), value).is_none() {
            order.push(name);
        }
    }
    Ok(Value::Array(
        order
            .into_iter()
            .map(|name| json!([name, normalized.remove(&name).unwrap_or(Value::Null)]))
            .collect(),
    ))
}

fn normalize_param_attribute(value: &Value) -> Value {
    if is_encoded_param_attribute(value) {
        return value.clone();
    }
    encode_json_value(value)
}

fn is_encoded_param_attribute(value: &Value) -> bool {
    match value {
        Value::Object(map) => map.contains_key("__type"),
        Value::Array(items) => items
            .iter()
            .all(|item| matches!(item, Value::Object(map) if map.contains_key("__type"))),
        _ => false,
    }
}

fn python_str(value: &Value) -> String {
    match value {
        Value::String(text) => text.clone(),
        Value::Null => "None".into(),
        Value::Bool(true) => "True".into(),
        Value::Bool(false) => "False".into(),
        Value::Number(number) => number.to_string(),
        other => other.to_string(),
    }
}

fn canonicalize_value(value: &Value, path: &[String]) -> Result<Value, CanonError> {
    match value {
        Value::Object(map) => {
            let deadline_path = path.len() == 2 && path[0] == "dag" && path[1] == "deadline";
            let rewritten;
            let map = if deadline_path {
                let mut deadline = match map.get("__type").and_then(Value::as_str) {
                    Some("deadline_alert") => match map.get("__var") {
                        Some(Value::Object(inner)) => inner.clone(),
                        _ => return Err(CanonError::Invalid),
                    },
                    _ => map.clone(),
                };
                deadline.entry("name".to_string()).or_insert(Value::Null);
                if let Some(interval) = deadline.get("interval") {
                    let seconds = match interval {
                        Value::Number(number) => number.as_f64(),
                        _ => None,
                    };
                    if let Some(seconds) = seconds
                        && let Some(encoded) = serde_json::Number::from_f64(seconds)
                    {
                        deadline.insert(
                            "interval".into(),
                            json!({
                                "__classname__": "datetime.timedelta",
                                "__version__": 2,
                                "__data__": encoded,
                            }),
                        );
                    }
                }
                rewritten = deadline;
                &rewritten
            } else {
                map
            };
            let mut entries: Vec<(&String, &Value)> = map.iter().collect();
            entries.sort_by(|left, right| left.0.cmp(right.0));
            let mut out = Map::new();
            for (key, item) in entries {
                let mut child = path.to_vec();
                child.push(key.clone());
                out.insert(key.clone(), canonicalize_value(item, &child)?);
            }
            Ok(Value::Object(out))
        }
        Value::Array(items) => {
            let mut values = Vec::with_capacity(items.len());
            for item in items {
                values.push(canonicalize_value(item, path)?);
            }
            if path.len() == 2 && path[0] == "dag" && path[1] == "tasks" {
                return keyed_list(values, path, task_key);
            }
            if path.len() == 2 && path[0] == "dag" && path[1] == "dag_dependencies" {
                return keyed_list(values, path, dependency_key);
            }
            if is_order_insensitive_list(path) {
                return keyed_list(values, path, string_key);
            }
            if is_group_dependency_path(path) {
                let set: BTreeSet<String> = values
                    .iter()
                    .filter_map(Value::as_str)
                    .map(str::to_string)
                    .collect();
                return Ok(Value::Array(set.into_iter().map(Value::String).collect()));
            }
            Ok(Value::Array(values))
        }
        other => Ok(other.clone()),
    }
}

fn is_order_insensitive_list(path: &[String]) -> bool {
    path.len() == 2 && path[0] == "dag" && matches!(path[1].as_str(), "tags" | "allowed_run_types")
}

fn is_keyed_collection_path(path: &[String]) -> bool {
    path.len() == 2
        && path[0] == "dag"
        && matches!(
            path[1].as_str(),
            "tasks" | "dag_dependencies" | "tags" | "allowed_run_types"
        )
}

fn is_group_dependency_path(path: &[String]) -> bool {
    if path.len() < 3 || path[0] != "dag" || path[1] != "task_group" {
        return false;
    }
    if !matches!(
        path[path.len() - 1].as_str(),
        "downstream_task_ids" | "upstream_task_ids" | "downstream_group_ids" | "upstream_group_ids"
    ) {
        return false;
    }
    let nesting = &path[2..path.len() - 1];
    nesting.len().is_multiple_of(2) && nesting.iter().step_by(2).all(|name| name == "children")
}

fn keyed_list(
    values: Vec<Value>,
    path: &[String],
    key_getter: fn(&Value) -> Result<String, CanonError>,
) -> Result<Value, CanonError> {
    let mut keyed: BTreeMap<String, Value> = BTreeMap::new();
    for value in values {
        let key = key_getter(&value)?;
        if let Some(existing) = keyed.get(&key) {
            if is_order_insensitive_list(path)
                || (path.len() == 2
                    && path[0] == "dag"
                    && path[1] == "dag_dependencies"
                    && existing == &value)
            {
                continue;
            }
            return Err(CanonError::Invalid);
        }
        keyed.insert(key, value);
    }
    Ok(Value::Object(keyed.into_iter().collect()))
}

fn task_key(task: &Value) -> Result<String, CanonError> {
    let Value::Object(task) = task else {
        return Err(CanonError::Invalid);
    };
    let data = task
        .get("__var")
        .cloned()
        .unwrap_or_else(|| Value::Object(task.clone()));
    let Value::Object(data) = data else {
        return Err(CanonError::Invalid);
    };
    data.get("task_id")
        .and_then(Value::as_str)
        .map(str::to_string)
        .ok_or(CanonError::Invalid)
}

fn string_key(value: &Value) -> Result<String, CanonError> {
    value
        .as_str()
        .map(str::to_string)
        .ok_or(CanonError::Invalid)
}

fn dependency_key(dependency: &Value) -> Result<String, CanonError> {
    let Value::Object(dependency) = dependency else {
        return Err(CanonError::Invalid);
    };
    let mut dependency = dependency.clone();
    dependency.remove("label");
    let components = [
        dependency
            .get("dependency_type")
            .cloned()
            .unwrap_or(Value::Null),
        dependency
            .get("dependency_id")
            .cloned()
            .unwrap_or(Value::Null),
        dependency.get("source").cloned().unwrap_or(Value::Null),
        dependency.get("target").cloned().unwrap_or(Value::Null),
    ];
    serde_json::to_string(&Value::Array(components.to_vec())).map_err(|_| CanonError::Invalid)
}

// ---------------------------------------------------------------------------------------------
// The change walk (`dag_version_diff.py:944-1284`).
// ---------------------------------------------------------------------------------------------

struct Collector {
    changes: Vec<Change>,
    record_count: i64,
    max_changes: i64,
    include_values: bool,
    truncated: bool,
    redacted: HashMap<(Vec<String>, &'static str), usize>,
}

impl Collector {
    fn new(max_changes: i64, include_values: bool) -> Self {
        Self {
            changes: Vec::new(),
            record_count: 0,
            max_changes,
            include_values,
            truncated: false,
            redacted: HashMap::new(),
        }
    }

    fn add(&mut self, path: &[String], operation: &'static str, before: &Side, after: &Side) {
        let public_path = public_path(path);
        if !self.include_values
            && let Some(index) = self.redacted.get(&(public_path.clone(), operation))
        {
            self.changes[*index].occurrence_count += 1;
            return;
        }
        self.record_count += 1;
        if self.record_count > self.max_changes {
            self.truncated = true;
            return;
        }
        let category = category(&public_path);
        let change = Change {
            path: format_path(if self.include_values {
                path
            } else {
                &public_path
            }),
            operation,
            category,
            impact: impact(category),
            occurrence_count: 1,
            before_digest: self.include_values.then(|| digest_field(before)).flatten(),
            after_digest: self.include_values.then(|| digest_field(after)).flatten(),
            before_value: self.include_values.then(|| side_field(before)).flatten(),
            after_value: self.include_values.then(|| side_field(after)).flatten(),
        };
        if !self.include_values {
            self.redacted
                .insert((public_path, operation), self.changes.len());
        }
        self.changes.push(change);
    }
}

fn collect_changes(
    before: Option<&Value>,
    after: Option<&Value>,
    path: &mut Vec<String>,
    collector: &mut Collector,
) {
    match (before, after) {
        (Some(Value::Object(before)), Some(Value::Object(after))) => {
            if is_task_mapping_path(path) {
                collect_task_changes(before, after, path, collector);
                return;
            }
            if is_task_group_mapping_path(path) {
                collect_public_field_changes(before, after, path, &group_fields(), collector);
                return;
            }
            if path.len() == 2 && path[0] == "dag" && path[1] == "default_args" {
                collect_default_args_changes(before, after, path, collector);
                return;
            }
            if !should_recurse_mapping(path) {
                if before != after {
                    collector.add(
                        path,
                        "changed",
                        &Side::Value(Value::Object(before.clone())),
                        &Side::Value(Value::Object(after.clone())),
                    );
                }
                return;
            }
            let keys: BTreeSet<&String> = before.keys().chain(after.keys()).collect();
            for key in keys {
                path.push(key.clone());
                collect_changes(before.get(key), after.get(key), path, collector);
                path.pop();
                if collector.truncated {
                    return;
                }
            }
        }
        (Some(Value::Array(before)), Some(Value::Array(after))) => {
            if is_task_group_child_path(path)
                && before.len() == 2
                && after.len() == 2
                && before[0].as_str() == Some("taskgroup")
                && after[0].as_str() == Some("taskgroup")
                && before[1].is_object()
                && after[1].is_object()
            {
                path.push("1".into());
                collect_changes(Some(&before[1]), Some(&after[1]), path, collector);
                path.pop();
                return;
            }
            if before != after {
                collector.add(
                    path,
                    "changed",
                    &Side::Value(Value::Array(before.clone())),
                    &Side::Value(Value::Array(after.clone())),
                );
            }
        }
        _ => match (before, after) {
            (None, None) => {}
            (None, Some(after)) => {
                collector.add(path, "added", &Side::Missing, &Side::Value(after.clone()))
            }
            (Some(before), None) => collector.add(
                path,
                "removed",
                &Side::Value(before.clone()),
                &Side::Missing,
            ),
            (Some(before), Some(after)) => {
                if before != after {
                    collector.add(
                        path,
                        "changed",
                        &Side::Value(before.clone()),
                        &Side::Value(after.clone()),
                    );
                }
            }
        },
    }
}

fn collect_task_changes(
    before: &Map<String, Value>,
    after: &Map<String, Value>,
    path: &mut Vec<String>,
    collector: &mut Collector,
) {
    let (before, after, public_fields) = if path.len() == 3 {
        path.push("__type".into());
        collect_changes(before.get("__type"), after.get("__type"), path, collector);
        path.pop();
        if collector.truncated {
            return;
        }
        let (Some(Value::Object(before_var)), Some(Value::Object(after_var))) =
            (before.get("__var"), after.get("__var"))
        else {
            return;
        };
        (
            before_var,
            after_var,
            if before_var.get("_is_mapped").is_some_and(truthy)
                && after_var.get("_is_mapped").is_some_and(truthy)
            {
                task_fields()
            } else {
                task_fields()
                    .into_iter()
                    .filter(|field| *field != "partial_kwargs")
                    .collect()
            },
        )
    } else {
        (before, after, partial_task_fields())
    };
    collect_public_field_changes(before, after, path, &public_fields, collector);
}

fn collect_default_args_changes(
    before: &Map<String, Value>,
    after: &Map<String, Value>,
    path: &mut Vec<String>,
    collector: &mut Collector,
) {
    if !is_encoded_default_args(before) || !is_encoded_default_args(after) {
        if before != after {
            collector.add(
                path,
                "changed",
                &Side::Value(Value::Object(before.clone())),
                &Side::Value(Value::Object(after.clone())),
            );
        }
        return;
    }
    let (Some(Value::Object(before)), Some(Value::Object(after))) =
        (before.get("__var"), after.get("__var"))
    else {
        return;
    };
    collect_public_field_changes(before, after, path, &default_args_fields(), collector);
}

fn is_encoded_default_args(value: &Map<String, Value>) -> bool {
    value.get("__type").and_then(Value::as_str) == Some("dict")
        && value.get("__var").is_some_and(Value::is_object)
}

fn collect_public_field_changes(
    before: &Map<String, Value>,
    after: &Map<String, Value>,
    path: &mut Vec<String>,
    public_fields: &[String],
    collector: &mut Collector,
) {
    let keys: BTreeSet<&String> = before
        .keys()
        .chain(after.keys())
        .filter(|key| public_fields.iter().any(|field| field == *key))
        .collect();
    for key in keys {
        path.push(key.clone());
        collect_changes(before.get(key), after.get(key), path, collector);
        path.pop();
        if collector.truncated {
            return;
        }
    }
    let mut before_custom = Map::new();
    for (key, value) in before {
        if !public_fields.iter().any(|field| field == key) {
            before_custom.insert(key.clone(), value.clone());
        }
    }
    let mut after_custom = Map::new();
    for (key, value) in after {
        if !public_fields.iter().any(|field| field == key) {
            after_custom.insert(key.clone(), value.clone());
        }
    }
    if before_custom != after_custom {
        path.push("custom_fields".into());
        collector.add(
            path,
            "changed",
            &Side::Value(Value::Object(before_custom)),
            &Side::Value(Value::Object(after_custom)),
        );
        path.pop();
    }
}

fn is_task_mapping_path(path: &[String]) -> bool {
    path.len() >= 2
        && path[0] == "dag"
        && path[1] == "tasks"
        && (path.len() == 3 || (path.len() == 4 && path[3] == "partial_kwargs"))
}

struct TaskGroupPath {
    field_index: usize,
    id_positions: Vec<usize>,
    remainder: Vec<String>,
}

fn classify_task_group_path(path: &[String]) -> Option<TaskGroupPath> {
    if path.len() < 2 || path[0] != "dag" || path[1] != "task_group" {
        return None;
    }
    let mut index = 2;
    let mut id_positions = Vec::new();
    while path.len() >= index + 2 && path[index] == "children" {
        id_positions.push(index + 1);
        if path.len() < index + 3 || path[index + 2] != "1" {
            break;
        }
        index += 3;
    }
    Some(TaskGroupPath {
        field_index: index,
        id_positions,
        remainder: path[index..].to_vec(),
    })
}

fn is_task_group_mapping_path(path: &[String]) -> bool {
    classify_task_group_path(path).is_some_and(|group| group.remainder.is_empty())
}

fn is_task_group_child_path(path: &[String]) -> bool {
    classify_task_group_path(path)
        .is_some_and(|group| group.remainder.len() == 2 && group.remainder[0] == "children")
}

fn should_recurse_mapping(path: &[String]) -> bool {
    if path.is_empty()
        || (path.len() == 1 && (path[0] == "dag" || path[0] == "provenance"))
        || is_keyed_collection_path(path)
    {
        return true;
    }
    classify_task_group_path(path).is_some_and(|group| group.remainder == ["children"])
}

fn public_path(path: &[String]) -> Vec<String> {
    if !path.is_empty() && path[0] != "dag" && path[0] != "provenance" {
        return vec!["custom_fields".into()];
    }
    if let Some(group) = classify_task_group_path(path) {
        let mut masked = path.to_vec();
        for position in &group.id_positions {
            masked[*position] = "*".into();
        }
        if !group.remainder.is_empty()
            && !group_fields()
                .iter()
                .any(|field| field == &group.remainder[0])
        {
            return masked[..group.field_index]
                .iter()
                .cloned()
                .chain(std::iter::once("custom_fields".into()))
                .collect();
        }
        return masked;
    }
    let mut path = path.to_vec();
    if path.len() >= 3 && is_keyed_collection_path(&path[..2]) {
        path[2] = "*".into();
    }
    if path.len() >= 4 && path[0] == "dag" && path[1] == "tasks" {
        let field_index = if path[3] == "partial_kwargs" && path.len() >= 5 {
            4
        } else {
            3
        };
        let fields = if field_index == 4 {
            partial_task_fields()
        } else {
            task_fields()
        };
        if !fields.iter().any(|field| field == &path[field_index]) {
            return path[..field_index]
                .iter()
                .cloned()
                .chain(std::iter::once("custom_fields".into()))
                .collect();
        }
    }
    path
}

fn format_path(path: &[String]) -> String {
    let mut out = String::new();
    for component in path {
        out.push('/');
        out.push_str(&component.replace('~', "~0").replace('/', "~1"));
    }
    out
}

fn category(path: &[String]) -> &'static str {
    if path.first().is_some_and(|root| root == "provenance") {
        return "provenance";
    }
    let field: Option<&str> = if path.len() >= 2 && path[0] == "dag" && path[1] == "tasks" {
        let mut field = path.get(3).map(String::as_str);
        if field == Some("partial_kwargs") && path.len() >= 5 {
            field = path.get(4).map(String::as_str);
        }
        field
    } else if path.len() >= 3 && path[0] == "dag" && path[1] == "default_args" {
        path.get(2).map(String::as_str)
    } else if path.first().is_some_and(|root| root == "dag") {
        let field = path.get(1).map(String::as_str).unwrap_or("");
        if field == "task_group"
            && let Some(group) = classify_task_group_path(path)
            && group
                .remainder
                .first()
                .is_some_and(|field| group_metadata_fields().iter().any(|item| item == field))
        {
            return "metadata";
        }
        return dag_field_category(field).unwrap_or("unknown");
    } else {
        return "unknown";
    };

    // Unclassified task fields fall back to `task`, over-reporting impact rather than under it.
    if let Some(field) = field {
        if field.contains("callback") {
            return "callback";
        }
        if matches!(field, "inlets" | "outlets") {
            return "asset";
        }
        if field == "params" {
            return "param";
        }
        if field == "downstream_task_ids" {
            return "dependency";
        }
        if matches!(
            field,
            "_operator_name"
                | "doc"
                | "doc_json"
                | "doc_md"
                | "doc_rst"
                | "doc_yaml"
                | "owner"
                | "ui_color"
                | "ui_fgcolor"
                | "_task_display_name"
                | "task_display_name"
        ) {
            return "metadata";
        }
    }
    "task"
}

fn dag_field_category(field: &str) -> Option<&'static str> {
    Some(match field {
        "_concurrency"
        | "allowed_run_types"
        | "catchup"
        | "dagrun_timeout"
        | "end_date"
        | "fail_fast"
        | "is_paused_upon_creation"
        | "max_active_runs"
        | "max_active_tasks"
        | "max_consecutive_failed_dag_runs"
        | "start_date"
        | "timetable"
        | "timezone" => "schedule",
        "_processor_dags_folder" | "bundle_name" | "fileloc" | "relative_fileloc" => "provenance",
        "access_control" => "authorization",
        "dag_dependencies" => "dependency",
        "dag_id" | "dag_display_name" | "description" | "doc_md" | "edge_info" | "owner_links"
        | "tags" => "metadata",
        "deadline" => "deadline",
        "default_args"
        | "disable_bundle_versioning"
        | "render_template_as_native_obj"
        | "rerun_with_latest_version"
        | "task_group"
        | "tasks" => "task",
        "has_on_failure_callback" | "has_on_success_callback" => "callback",
        "params" => "param",
        "fail_stop" | "on_failure_callback" | "on_success_callback" | "schedule" => "schedule",
        _ => return None,
    })
}

fn impact(category: &str) -> &'static str {
    match category {
        "provenance" => "provenance",
        "metadata" => "metadata",
        "authorization" => "authorization",
        "task" | "dependency" | "schedule" | "param" | "asset" | "deadline" | "callback" => {
            "execution"
        }
        _ => "unknown",
    }
}

fn task_fields() -> Vec<String> {
    [
        "__type",
        "_can_skip_downstream",
        "_disallow_kwargs_override",
        "_expand_input_attr",
        "_is_empty",
        "_is_mapped",
        "_is_sensor",
        "_logger_name",
        "_needs_expansion",
        "_operator_extra_links",
        "_operator_name",
        "_task_display_name",
        "_task_module",
        "allow_nested_operators",
        "depends_on_past",
        "do_xcom_push",
        "doc",
        "doc_json",
        "doc_md",
        "doc_rst",
        "doc_yaml",
        "downstream_task_ids",
        "email",
        "email_on_failure",
        "email_on_retry",
        "end_date",
        "execution_timeout",
        "executor",
        "executor_config",
        "expand_input",
        "has_on_execute_callback",
        "has_on_failure_callback",
        "has_on_retry_callback",
        "has_on_skipped_callback",
        "has_on_success_callback",
        "has_retry_policy",
        "ignore_first_depends_on_past",
        "inlets",
        "is_setup",
        "is_stub",
        "is_teardown",
        "map_index_template",
        "max_active_tis_per_dag",
        "max_active_tis_per_dagrun",
        "max_retry_delay",
        "multiple_outputs",
        "on_failure_fail_dagrun",
        "op_kwargs_expand_input",
        "outlets",
        "owner",
        "params",
        "partial_kwargs",
        "pool",
        "pool_slots",
        "priority_weight",
        "python_callable_name",
        "queue",
        "render_template_as_native_obj",
        "reschedule",
        "resources",
        "retries",
        "retry_delay",
        "retry_exponential_backoff",
        "returns_dag_result",
        "run_as_user",
        "start_date",
        "start_from_trigger",
        "start_trigger_args",
        "task_id",
        "task_type",
        "template_ext",
        "template_fields",
        "template_fields_renderers",
        "trigger_rule",
        "ui_color",
        "ui_fgcolor",
        "wait_for_downstream",
        "wait_for_past_depends_before_skipping",
        "weight_rule",
    ]
    .into_iter()
    .map(str::to_string)
    .collect()
}

fn partial_task_fields() -> Vec<String> {
    let mut fields = task_fields();
    fields.push("task_display_name".into());
    fields
}

fn default_args_fields() -> Vec<String> {
    partial_task_fields()
        .into_iter()
        .filter(|field| field != "__type")
        .collect()
}

fn group_fields() -> Vec<String> {
    let mut fields: Vec<String> = group_metadata_fields()
        .iter()
        .map(|field| field.to_string())
        .collect();
    fields.extend(
        [
            "_group_id",
            "prefix_group_id",
            "children",
            "upstream_group_ids",
            "downstream_group_ids",
            "upstream_task_ids",
            "downstream_task_ids",
            "expand_input",
            "is_mapped",
            "loop",
        ]
        .into_iter()
        .map(str::to_string),
    );
    fields
}

fn group_metadata_fields() -> &'static [&'static str] {
    &[
        "group_display_name",
        "tooltip",
        "doc_md",
        "ui_color",
        "ui_fgcolor",
    ]
}

fn digest(side: &Value) -> String {
    let mut hasher = Sha256::new();
    hasher.update(canonical_json(side).as_bytes());
    format!("sha256:{}", hex(&hasher.finalize()))
}

fn hex(bytes: &[u8]) -> String {
    const DIGITS: &[u8; 16] = b"0123456789abcdef";
    let mut out = String::with_capacity(bytes.len() * 2);
    for byte in bytes {
        out.push(DIGITS[(byte >> 4) as usize] as char);
        out.push(DIGITS[(byte & 0x0f) as usize] as char);
    }
    out
}

/// `json.dumps(value, ensure_ascii=False, separators=(",", ":"), sort_keys=True)`.
fn canonical_json(value: &Value) -> String {
    match value {
        Value::Null => "null".into(),
        Value::Bool(true) => "true".into(),
        Value::Bool(false) => "false".into(),
        Value::Number(number) => number.to_string(),
        Value::String(text) => serde_json::to_string(text).expect("a string always encodes"),
        Value::Array(items) => {
            let mut out = String::from("[");
            for (index, item) in items.iter().enumerate() {
                if index > 0 {
                    out.push(',');
                }
                out.push_str(&canonical_json(item));
            }
            out.push(']');
            out
        }
        Value::Object(map) => {
            let mut keys: Vec<&String> = map.keys().collect();
            keys.sort();
            let mut out = String::from("{");
            for (index, key) in keys.into_iter().enumerate() {
                if index > 0 {
                    out.push(',');
                }
                out.push_str(&serde_json::to_string(key).expect("a key always encodes"));
                out.push(':');
                out.push_str(&canonical_json(&map[key]));
            }
            out.push('}');
            out
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn params_normalize_preserves_stored_order() {
        let params = json!([["region", "us-east"], ["limit", 10]]);
        assert_eq!(
            normalize_params(&params).expect("params normalize"),
            json!([
                ["region", {"default": "us-east", "description": null,
                            "schema": {"__type": "dict", "__var": {}}, "source": null}],
                ["limit", {"default": 10, "description": null,
                           "schema": {"__type": "dict", "__var": {}}, "source": null}]
            ])
        );
    }

    #[test]
    fn public_paths_mask_the_names_they_would_leak() {
        let path = |parts: &[&str]| {
            parts
                .iter()
                .map(|part| part.to_string())
                .collect::<Vec<_>>()
        };
        assert_eq!(
            public_path(&path(&["dag", "tasks", "first", "bash_command"])),
            path(&["dag", "tasks", "*", "custom_fields"])
        );
        assert_eq!(
            public_path(&path(&["dag", "tasks", "first", "retries"])),
            path(&["dag", "tasks", "*", "retries"])
        );
        assert_eq!(
            public_path(&path(&["dag", "task_group", "children", "group_a"])),
            path(&["dag", "task_group", "children", "*"])
        );
        assert_eq!(
            public_path(&path(&["secret_root"])),
            path(&["custom_fields"])
        );
    }

    #[test]
    fn redacted_records_merge_by_public_path_and_operation() {
        let mut collector = Collector::new(500, false);
        let mut path = vec![
            "dag".to_string(),
            "tasks".to_string(),
            "first".to_string(),
            "retries".to_string(),
        ];
        collector.add(
            &path,
            "changed",
            &Side::Value(json!(1)),
            &Side::Value(json!(2)),
        );
        path[2] = "second".into();
        collector.add(
            &path,
            "changed",
            &Side::Value(json!(3)),
            &Side::Value(json!(4)),
        );
        assert_eq!(collector.changes.len(), 1);
        assert_eq!(collector.changes[0].occurrence_count, 2);
        assert!(collector.changes[0].before_value.is_none());
    }

    #[test]
    fn canonical_json_sorts_keys_and_keeps_json_types() {
        assert_eq!(
            canonical_json(&json!({"b": 1, "a": [true, null, 1.0]})),
            r#"{"a":[true,null,1.0],"b":1}"#
        );
    }

    #[test]
    fn deadlines_upgrade_legacy_seconds() {
        let value = json!({"__type": "deadline_alert", "__var": {"interval": 30, "name": "x"}});
        assert_eq!(
            canonicalize_value(&value, &["dag".into(), "deadline".into()]).expect("deadline"),
            json!({
                "name": "x",
                "interval": {"__classname__": "datetime.timedelta", "__version__": 2, "__data__": 30.0}
            })
        );
    }
}
