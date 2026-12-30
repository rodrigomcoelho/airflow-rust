//! `POST /execution/dag-runs/{dag_id}/{run_id}` — `TriggerDagRunOperator`'s call.
//!
//! Sources: `execution_api/routes/dag_runs.py:85-175` (validations, error shapes, 204),
//! `api/common/trigger_dag.py:90-143` (`run_type=operator_triggered`, `triggered_by=OPERATOR`,
//! interval from `run_after`, no pinned dag version) and `models/dagrun.py:519-532` (run id rules).

use chrono::{DateTime, Utc};
use serde::Deserialize;
use serde_json::{Value, json};
use sqlx::{PgPool, Row};

use crate::port::ExecutionError;

/// `TriggerDAGRunPayload` (`datamodels/dagrun.py`), `extra="forbid"`.
#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TriggerPayload {
    pub logical_date: Option<DateTime<Utc>>,
    pub run_after: Option<DateTime<Utc>>,
    pub conf: Option<Value>,
    /// Accepted for parity; the reference route does not read it.
    #[serde(default)]
    pub reset_dag_run: Option<bool>,
    pub partition_key: Option<String>,
    pub note: Option<String>,
}

fn not_found(dag_id: &str) -> ExecutionError {
    ExecutionError::NotFound(json!({
        "reason": "not_found",
        "message": format!("Dag with dag_id: '{dag_id}' not found"),
    }))
}

fn rejected(reason: &str, message: String) -> ExecutionError {
    ExecutionError::Refused(json!({ "reason": reason, "message": message }))
}

/// `FORBIDDEN_XCOM_KEYS` (`airflow._shared.serialization`): the serde envelope keys.
const RESERVED_KEYS: [&str; 8] = [
    "__cache__",
    "__classname__",
    "__data__",
    "__id__",
    "__source",
    "__type",
    "__var",
    "__version__",
];

/// `find_reserved_keys` (`core_api/datamodels/common.py:39-84`): the first mapping holding a
/// reserved key, depth first and in insertion order; string values are not decoded.
fn find_reserved_keys(value: &Value, root: &str) -> Option<(String, Vec<String>)> {
    match value {
        Value::Object(mapping) => {
            let mut found: Vec<String> = RESERVED_KEYS
                .iter()
                .filter(|key| mapping.contains_key(**key))
                .map(|key| (*key).to_string())
                .collect();
            if !found.is_empty() {
                found.sort();
                return Some((root.to_string(), found));
            }
            mapping
                .iter()
                .find_map(|(key, item)| find_reserved_keys(item, &format!("{root}.{key}")))
        }
        Value::Array(items) => items
            .iter()
            .enumerate()
            .find_map(|(index, item)| find_reserved_keys(item, &format!("{root}[{index}]"))),
        _ => None,
    }
}

/// `TriggerDAGRunPayload._check_reserved_keys` (`execution_api/datamodels/dagrun.py:33-41`):
/// a conf holding a serialization envelope key is a pydantic `value_error`, so 422.
fn check_conf_reserved_keys(conf: &Value) -> Result<(), ExecutionError> {
    let Some((path, keys)) = find_reserved_keys(conf, "conf") else {
        return Ok(());
    };
    let message = format!(
        "{path} contains reserved serialization keys: {}. These keys are reserved for internal use.",
        keys.join(", ")
    );
    Err(ExecutionError::InvalidPayload(json!([{
        "type": "value_error",
        "loc": ["body", "conf"],
        "msg": format!("Value error, {message}"),
        "input": conf,
        // FastAPI encodes pydantic's ctx: the ValueError object becomes an empty object.
        "ctx": {"error": {}},
    }])))
}

/// `DagRun.validate_run_id` for a non-manual run: no `..`, and either the timestamp form or
/// `[scheduler] allowed_run_id_pattern` (`models/dagrun.py:519-532`).
fn validate_run_id(run_id: &str) -> Result<(), String> {
    if run_id.contains("..") {
        return Err(format!(
            "The run_id '{run_id}' must not contain '..' to prevent path traversal"
        ));
    }
    let allowed = "^[A-Za-z0-9_.~:+-]+$";
    let timestamp_form = run_id.split_once("__").is_some_and(|(prefix, suffix)| {
        matches!(prefix, "manual" | "scheduled" | "asset_triggered")
            && suffix.len() == 25
            && suffix.ends_with("+00:00")
            && suffix.as_bytes().get(10) == Some(&b'T')
    });
    if timestamp_form
        || run_id
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || "_.~:+-".contains(c))
    {
        return Ok(());
    }
    Err(format!(
        "The run_id provided '{run_id}' does not match regex pattern '{allowed}' or '^(?:manual|scheduled|asset_triggered)__(?:\\d{{4}}-\\d{{2}}-\\d{{2}}T\\d{{2}}:\\d{{2}}:\\d{{2}}\\+00:00)$'"
    ))
}

/// `triggering_user_name` of the run that owns the calling task instance
/// (`routes/dag_runs.py:130-131`).
async fn triggering_user(
    pool: &PgPool,
    parent_ti_id: Option<&str>,
) -> Result<Option<String>, ExecutionError> {
    let Some(parent) = parent_ti_id else {
        return Ok(None);
    };
    let Ok(parent) = uuid::Uuid::parse_str(parent) else {
        return Ok(None);
    };
    let name: Option<Option<String>> = sqlx::query_scalar(
        r#"
        select dr.triggering_user_name
          from task_instance ti
          join dag_run dr on dr.dag_id = ti.dag_id and dr.run_id = ti.run_id
         where ti.id = $1
        "#,
    )
    .bind(parent)
    .fetch_optional(pool)
    .await?;
    Ok(name.flatten())
}

/// Create the operator-triggered run and its task instances. The caller answers 204.
pub async fn trigger(
    pool: &PgPool,
    dag_id: &str,
    run_id: &str,
    payload: &TriggerPayload,
    parent_ti_id: Option<&str>,
) -> Result<(), ExecutionError> {
    if let Some(conf) = &payload.conf {
        check_conf_reserved_keys(conf)?;
    }
    let dag = sqlx::query(
        r#"
        select is_stale, has_import_errors, allowed_run_types, bundle_version,
               timetable_partitioned
          from dag
         where dag_id = $1 and not is_stale
         limit 1
        "#,
    )
    .bind(dag_id)
    .fetch_optional(pool)
    .await?
    .ok_or_else(|| not_found(dag_id))?;

    if dag
        .try_get::<Option<bool>, _>("has_import_errors")?
        .unwrap_or(false)
    {
        return Err(rejected(
            "import_errors",
            format!("Dag with dag_id '{dag_id}' has import errors and cannot be triggered"),
        ));
    }
    let allowed: Option<Value> = dag.try_get("allowed_run_types")?;
    if let Some(Value::Array(types)) = allowed
        && !types
            .iter()
            .any(|value| value.as_str() == Some("operator_triggered"))
    {
        return Err(rejected(
            "denied_run_type",
            format!("Dag with dag_id '{dag_id}' does not allow operator-triggered runs"),
        ));
    }

    let latest = sqlx::query(
        r#"
        select v.id::text as id, s.data as data, s.data_compressed
          from dag_version v
          left join serialized_dag s on s.dag_version_id = v.id
         where v.dag_id = $1
         order by v.version_number desc
         limit 1
        "#,
    )
    .bind(dag_id)
    .fetch_optional(pool)
    .await?
    .ok_or_else(|| {
        ExecutionError::NotFound(json!({
            "reason": "not_found",
            "message": format!("The Dag with ID: `{dag_id}` was not found"),
        }))
    })?;
    let version_id: String = latest.get("id");
    let data = airflow_db::serialized_row_data(&latest)?.unwrap_or_default();
    let serialized = data.get("dag").cloned().unwrap_or(Value::Null);

    validate_run_id(run_id).map_err(|message| rejected("value_error", message))?;

    // The timetable object decides (`Dag.validate_partition_key`,
    // `serialization/definitions/dag.py:582-610`); the `dag` column is its denormalized
    // `partitioned` flag and still knows custom timetables this port cannot decode.
    let timetable = airflow_timetable::from_serialized(&serialized["timetable"]).ok();
    let partitioned = dag
        .try_get::<Option<bool>, _>("timetable_partitioned")?
        .unwrap_or(false)
        || timetable.as_ref().is_some_and(|t| t.partitioned());
    let partitioned_at_runtime = timetable
        .as_ref()
        .is_some_and(|t| t.partitioned_at_runtime());
    let mut partition_date = None;
    if let Some(partition_key) = &payload.partition_key {
        if !partitioned && !partitioned_at_runtime {
            return Err(rejected(
                "not_partitioned",
                format!(
                    "Dag '{dag_id}' is not a partitioned Dag and does not accept a partition_key."
                ),
            ));
        }
        if partition_key.trim().is_empty() {
            return Err(rejected(
                "invalid_partition_key",
                "partition_key must not be empty or whitespace-only.".to_string(),
            ));
        }
        if partition_key.chars().count() > 250 {
            return Err(rejected(
                "invalid_partition_key",
                format!(
                    "partition_key must be at most 250 characters; got {}.",
                    partition_key.chars().count()
                ),
            ));
        }
        let Some(timetable) = timetable.as_ref() else {
            // A custom timetable is user code; without the Python proxy there is nothing to
            // run its validation, and accepting the key silently would drop partition_date.
            return Err(ExecutionError::NotPorted(format!(
                "Dag '{dag_id}' uses a timetable this server does not implement; \
                 partition_key cannot be validated"
            )));
        };
        if matches!(
            timetable,
            airflow_timetable::Timetable::Never { partitioned: true }
        ) {
            // The partition date of a partitioned asset timetable comes from its mappers
            // (`timetables/simple.py:402-440`), which live in airflow-assets.
            match airflow_assets::events::partition_date(&serialized["timetable"], partition_key) {
                Ok(date) => partition_date = date,
                Err(airflow_assets::events::PartitionDateError::InvalidKey(message)) => {
                    return Err(rejected("invalid_partition_key", message));
                }
                Err(airflow_assets::events::PartitionDateError::Unsupported(message)) => {
                    return Err(ExecutionError::NotPorted(message));
                }
            }
        } else {
            match timetable.resolve_partition_date(Some(partition_key)) {
                Ok(date) => partition_date = date,
                Err(airflow_timetable::TimetableError::InvalidPartitionKey(message)) => {
                    return Err(rejected("invalid_partition_key", message));
                }
                Err(err) => return Err(ExecutionError::NotPorted(err.to_string())),
            }
        }
    }

    if let (Some(logical_date), Some(start)) = (
        payload.logical_date,
        serialized
            .get("default_args")
            .and_then(|args| args.get("start_date"))
            .and_then(Value::as_str)
            .and_then(|text| text.parse::<DateTime<Utc>>().ok()),
    ) && logical_date < start
    {
        return Err(rejected(
            "value_error",
            format!(
                "Logical date [{}] should be >= start_date [{}] from Dag's default_args",
                logical_date.to_rfc3339(),
                start.to_rfc3339()
            ),
        ));
    }

    let run_after = payload.run_after.unwrap_or_else(Utc::now);
    let interval = match payload.logical_date {
        Some(_) => Some(
            airflow_dags::timetable_child::manual_interval(&serialized["timetable"], run_after)
                .await
                .map_err(ExecutionError::Internal)?
                .ok_or_else(|| {
                    ExecutionError::NotPorted(format!(
                        "Dag '{dag_id}' uses a timetable this server does not implement; \
                         its data interval cannot be inferred"
                    ))
                })?,
        ),
        None => None,
    };

    let exists: bool = sqlx::query_scalar(
        "select exists(select 1 from dag_run where dag_id = $1 and run_id = $2)",
    )
    .bind(dag_id)
    .bind(run_id)
    .fetch_one(pool)
    .await?;
    if exists {
        return Err(ExecutionError::Conflict(json!({
            "reason": "already_exists",
            "message": format!("A run already exists for Dag '{dag_id}' with run_id '{run_id}'"),
        })));
    }

    airflow_dags::params::validate_conf(&serialized["params"], payload.conf.as_ref())
        .map_err(|message| rejected("value_error", message))?;

    let triggering_user_name = triggering_user(pool, parent_ti_id).await?;
    let trace_id = uuid::Uuid::new_v4().simple().to_string();
    let span_id = &uuid::Uuid::new_v4().simple().to_string()[..16];
    let carrier = json!({ "traceparent": format!("00-{trace_id}-{span_id}-01") });

    let mut tx = pool.begin().await?;
    let run_pk: i32 = sqlx::query_scalar(
        r#"
        insert into dag_run (
            dag_id, queued_at, logical_date, state, run_id, run_type, triggered_by,
            triggering_user_name, conf, data_interval_start, data_interval_end, run_after,
            created_at, updated_at, clear_number, bundle_version, context_carrier,
            created_dag_version_id, partition_key, partition_date, log_template_id
        ) values (
            $1, now(), $2, 'queued', $3, 'operator_triggered', 'OPERATOR', $4, $5, $6, $7, $8,
            now(), now(), 0, $9, $10, $12::uuid, $11, $13, (select coalesce(max(id), 0) from log_template)
        )
        returning id
        "#,
    )
    .bind(dag_id)
    .bind(payload.logical_date)
    .bind(run_id)
    .bind(triggering_user_name)
    .bind(conf_or_empty(payload.conf.clone()))
    .bind(interval.map(|(start, _)| start))
    .bind(interval.map(|(_, end)| end))
    .bind(run_after)
    .bind(airflow_dags::resolved_bundle_version(
        &serialized,
        dag.try_get::<Option<String>, _>("bundle_version")?
            .as_deref(),
    ))
    .bind(json!({ "__var": carrier, "__type": "dict" }))
    .bind(&payload.partition_key)
    .bind(&version_id)
    .bind(partition_date)
    .fetch_one(&mut *tx)
    .await?;

    if let Some(note) = payload.note.as_deref() {
        sqlx::query(
            "insert into dag_run_note (dag_run_id, content, created_at, updated_at) values ($1, $2, now(), now())",
        )
        .bind(run_pk)
        .bind(note)
        .execute(&mut *tx)
        .await?;
    }

    airflow_dags::create_task_instances(
        &mut tx,
        dag_id,
        run_id,
        &version_id,
        &data,
        payload.logical_date,
        &carrier,
    )
    .await
    .map_err(|err| match err {
        airflow_dags::CreateTaskInstancesError::Database(err) => ExecutionError::from(err),
        airflow_dags::CreateTaskInstancesError::ExecutorConfig(err) => {
            ExecutionError::NotPorted(err.to_string())
        }
        // 3.4.1 lets the hook exception become a 500 and rolls the run back.
        airflow_dags::CreateTaskInstancesError::Hook(message) => ExecutionError::Internal(message),
    })?;
    airflow_dags::deadlines::create_for_run(&mut tx, dag_id, run_pk, &version_id).await?;
    tx.commit().await?;
    Ok(())
}

/// `_normalize_conf(conf)` leaves a JSON document untouched; a missing conf is `{}` (`DagRun.conf`).
fn conf_or_empty(conf: Option<Value>) -> Value {
    conf.unwrap_or_else(|| json!({}))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn run_ids_follow_the_reference_rules() {
        assert!(validate_run_id("operator__2026-11-19T00:00:00+00:00").is_ok());
        assert!(validate_run_id("child_run.1").is_ok());
        assert!(validate_run_id("bad id").is_err());
        assert!(validate_run_id("a..b").is_err());
    }

    #[test]
    fn conf_defaults_to_an_empty_object() {
        assert_eq!(conf_or_empty(None), json!({}));
    }

    #[test]
    fn reserved_conf_keys_are_rejected_like_the_reference() {
        let err = check_conf_reserved_keys(&json!({"__var": 1})).expect_err("reserved");
        assert_eq!(err.status(), 422);
        assert_eq!(
            err.body(),
            r#"{"detail":[{"type":"value_error","loc":["body","conf"],"msg":"Value error, conf contains reserved serialization keys: __var. These keys are reserved for internal use.","input":{"__var":1},"ctx":{"error":{}}}]}"#
        );
        // Nested mappings and lists carry their path; several keys are sorted.
        let err = check_conf_reserved_keys(&json!({"a": [{"__type": 1, "__var": 2}]}))
            .expect_err("nested");
        assert!(
            err.body()
                .contains("conf.a[0] contains reserved serialization keys: __type, __var."),
            "{}",
            err.body()
        );
        // Strings are not decoded into containers.
        assert!(check_conf_reserved_keys(&json!({"a": "{\"__var\": 1}"})).is_ok());
        assert!(check_conf_reserved_keys(&json!({"a": {"b": 1}})).is_ok());
    }
}
