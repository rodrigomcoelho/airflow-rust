//! Run-level deadlines: the `Deadline`/`Callback` rows a new DagRun gets from its Dag's deadline
//! alerts.
//!
//! Sources: `serialization/definitions/dag.py:744-860` (`_process_dagrun_deadline_alerts`),
//! `serialization/definitions/deadline.py:100-300` (the four DagRun references) and
//! `models/callback.py:224-260,299-322` (the triggerer/executor callback rows).

use chrono::{DateTime, Duration, Utc};
use serde_json::{Map, Value, json};
use sqlx::{Postgres, Row, Transaction};

/// The four DagRun deadline references (`SerializedReferenceModels.TYPES.DAGRUN`).
const DAGRUN_REFERENCES: [&str; 4] = [
    "DagRunQueuedAtDeadline",
    "DagRunLogicalDateDeadline",
    "FixedDatetimeDeadline",
    "AverageRuntimeDeadline",
];

fn parse_json(text: Option<String>) -> Value {
    text.and_then(|text| serde_json::from_str(&text).ok())
        .unwrap_or(Value::Null)
}

fn reference_name(reference: &Value) -> Option<&str> {
    reference.get("reference_type").and_then(Value::as_str)
}

/// `int(value)` from `SerializedVariableInterval.resolve`
/// (`serialization/definitions/deadline.py:337-363`): JSON ints and floats (truncated), numeric
/// strings, and booleans; anything else skips the alert.
fn python_seconds(value: &Value) -> Option<i64> {
    match value {
        Value::Bool(flag) => Some(i64::from(*flag)),
        Value::Number(number) => number.as_i64().or_else(|| {
            number
                .as_f64()
                .filter(|seconds| seconds.is_finite())
                .map(|seconds| seconds.trunc() as i64)
        }),
        Value::String(text) => {
            let cleaned: String = text
                .trim()
                .chars()
                .filter(|character| *character != '_')
                .collect();
            cleaned.parse::<i64>().ok()
        }
        _ => None,
    }
}

/// `Variable.get`'s value: `json.loads(val)` when it parses, else the raw text
/// (`models/variable.py:98-107`).
fn variable_seconds(stored: &str) -> Option<i64> {
    let value =
        serde_json::from_str::<Value>(stored).unwrap_or_else(|_| Value::String(stored.to_string()));
    python_seconds(&value)
}

/// `timedelta`'s range: 999999999 days, 23:59:59.999999 seconds.
const MAX_TIMEDELTA_SECONDS: u64 = 86_400_000_000_000;

/// `timedelta(seconds=int(value))`, skipping what raises `ValueError` or `OverflowError`.
fn variable_interval(stored: &str) -> Option<f64> {
    variable_seconds(stored)
        .filter(|seconds| seconds.unsigned_abs() <= MAX_TIMEDELTA_SECONDS)
        .map(|seconds| seconds as f64)
}

/// `resolve_deadline_alert_interval`: a serialized timedelta or a Variable-backed interval.
async fn interval_seconds(
    tx: &mut Transaction<'_, Postgres>,
    interval: &Value,
) -> Result<Option<f64>, sqlx::Error> {
    if let Some(seconds) = interval.as_f64() {
        return Ok(Some(seconds));
    }
    let classname = interval.get("__classname__").and_then(Value::as_str);
    let data = interval.get("__data__").cloned().unwrap_or(Value::Null);
    match classname {
        Some("datetime.timedelta") => Ok(data.as_f64()),
        // The Dag payload carries the SDK class; the core decoder accepts both spellings
        // (`serialization/decoders.py:198-204`).
        Some("airflow.sdk.definitions.deadline.VariableInterval")
        | Some("airflow.serialization.definitions.deadline.SerializedVariableInterval") => {
            let Some(key) = data.get("key").and_then(Value::as_str) else {
                return Ok(None);
            };
            let row = sqlx::query("select val, is_encrypted from variable where key = $1")
                .bind(key)
                .fetch_optional(&mut **tx)
                .await?;
            let Some(row) = row else { return Ok(None) };
            let stored: String = row.try_get("val")?;
            let encrypted: bool = row.try_get("is_encrypted")?;
            // shortcut: the metastore row only; the env-secrets backend is not consulted, so a
            // value supplied as AIRFLOW_VAR_<KEY> would not resolve here.
            let text = if encrypted {
                let keys = airflow_config::get("core", "fernet_key")
                    .filter(|keys| !keys.trim().is_empty());
                let Some(keys) = keys else { return Ok(None) };
                let Ok(plain) = airflow_fernet::decrypt(&stored, &keys) else {
                    return Ok(None);
                };
                let Ok(text) = String::from_utf8(plain) else {
                    return Ok(None);
                };
                text
            } else {
                stored
            };
            Ok(variable_interval(&text))
        }
        _ => Ok(None),
    }
}

/// `evaluate_with`: the base time the interval is added to, or `None` (`AverageRuntime` with too
/// few runs, a missing logical date, a custom reference).
async fn evaluate(
    tx: &mut Transaction<'_, Postgres>,
    dag_id: &str,
    reference: &Value,
    queued_at: DateTime<Utc>,
    logical_date: Option<DateTime<Utc>>,
) -> Result<Option<DateTime<Utc>>, sqlx::Error> {
    match reference_name(reference) {
        Some("DagRunQueuedAtDeadline") => Ok(Some(queued_at)),
        Some("DagRunLogicalDateDeadline") => Ok(logical_date),
        Some("FixedDatetimeDeadline") => Ok(reference
            .get("datetime")
            .and_then(Value::as_f64)
            .and_then(|seconds| {
                DateTime::from_timestamp(
                    seconds.trunc() as i64,
                    (seconds.fract().abs() * 1e9) as u32,
                )
            })),
        Some("AverageRuntimeDeadline") => {
            let max_runs = reference
                .get("max_runs")
                .and_then(Value::as_i64)
                .unwrap_or(10);
            let min_runs = reference
                .get("min_runs")
                .and_then(Value::as_i64)
                .unwrap_or(max_runs);
            let row = sqlx::query(
                r#"
                select avg(extract(epoch from end_date - start_date))::float8 as seconds,
                       count(*) as runs
                  from (
                    select start_date, end_date
                      from dag_run
                     where dag_id = $1 and state = 'success'
                       and start_date is not null and end_date is not null
                     order by logical_date desc
                     limit $2
                  ) completed
                "#,
            )
            .bind(dag_id)
            .bind(max_runs)
            .fetch_one(&mut **tx)
            .await?;
            let runs: i64 = row.try_get("runs")?;
            if runs < min_runs {
                return Ok(None);
            }
            let seconds: Option<f64> = row.try_get("seconds")?;
            Ok(seconds
                .map(|seconds| Utc::now() + Duration::milliseconds((seconds * 1000.0) as i64)))
        }
        _ => Ok(None),
    }
}

/// The SDK serde of a plain JSON mapping: `{"__var": {...}, "__type": "dict"}`.
fn serde_dict(value: &Value) -> Value {
    let encoded = match value {
        Value::Object(map) => map
            .iter()
            .map(|(key, value)| (key.clone(), serde_value(value)))
            .collect::<Map<_, _>>(),
        _ => Map::new(),
    };
    json!({"__var": encoded, "__type": "dict"})
}

fn serde_value(value: &Value) -> Value {
    match value {
        Value::Object(map) => {
            let encoded = map
                .iter()
                .map(|(key, value)| (key.clone(), serde_value(value)))
                .collect::<Map<_, _>>();
            json!({"__var": encoded, "__type": "dict"})
        }
        Value::Array(items) => Value::Array(items.iter().map(serde_value).collect()),
        other => other.clone(),
    }
}

/// The callback row's `type`, `fetch_method` and inner `data` for one alert callback definition.
fn callback_row(callback: &Value, dag_id: &str) -> Option<(&'static str, &'static str, Value)> {
    let classname = callback.get("__classname__").and_then(Value::as_str)?;
    let data = callback.get("__data__").cloned().unwrap_or(Value::Null);
    let path = data.get("path")?.as_str()?.to_string();
    let kwargs = data.get("kwargs").cloned().unwrap_or(json!({}));
    if classname.ends_with("AsyncCallback") {
        return Some((
            "triggerer",
            "import_path",
            json!({
                "path": path,
                "queue": data.get("queue").cloned().unwrap_or(Value::Null),
                "dag_id": dag_id,
                "kwargs": serde_dict(&kwargs),
                "prefix": "deadline_alerts",
            }),
        ));
    }
    if classname.ends_with("SyncCallback") {
        return Some((
            "executor",
            "import_path",
            json!({
                "path": path,
                "executor": data.get("executor").cloned().unwrap_or(Value::Null),
                "dag_id": dag_id,
                "kwargs": kwargs.as_object().map(|map| {
                    map.iter()
                        .map(|(key, value)| (key.clone(), serde_value(value)))
                        .collect::<Map<_, _>>()
                }).map(Value::Object).unwrap_or(json!({})),
                "kwargs_encoding": "serde",
                "prefix": "deadline_alerts",
            }),
        ));
    }
    None
}

/// `_recalculate_dagrun_queued_at_deadlines`: after a clear moves `queued_at`, recompute every
/// unmet deadline whose alert references `DagRunQueuedAtDeadline`. Decode/interval failures leave
/// the row unchanged, matching the reference's per-row try/except.
pub async fn recalculate_queued_at_deadlines(
    tx: &mut Transaction<'_, Postgres>,
    dagrun_pk: i32,
    dag_id: &str,
    queued_at: DateTime<Utc>,
    logical_date: Option<DateTime<Utc>>,
    now: DateTime<Utc>,
) -> Result<(), sqlx::Error> {
    let rows = sqlx::query(
        r#"
        select d.id::text as id, da.reference::text as reference, da.interval::text as interval
          from deadline d
          join deadline_alert da on da.id = d.deadline_alert_id
         where d.dagrun_id = $1
           and not d.missed
           and da.reference->>'reference_type' = 'DagRunQueuedAtDeadline'
        "#,
    )
    .bind(dagrun_pk)
    .fetch_all(&mut **tx)
    .await?;
    for row in rows {
        let id: String = row.try_get("id")?;
        let reference = parse_json(row.try_get("reference")?);
        let interval = parse_json(row.try_get("interval")?);
        if reference.get("__class_path").is_some() {
            continue;
        }
        let Some(seconds) = interval_seconds(tx, &interval).await? else {
            continue;
        };
        let Some(base) = evaluate(tx, dag_id, &reference, queued_at, logical_date).await? else {
            continue;
        };
        let Some(new_deadline_time) =
            base.checked_add_signed(Duration::milliseconds((seconds * 1000.0) as i64))
        else {
            continue;
        };
        sqlx::query(
            "update deadline set deadline_time = $2, last_updated_at = $3 where id = $1::uuid",
        )
        .bind(&id)
        .bind(new_deadline_time)
        .bind(now)
        .execute(&mut **tx)
        .await?;
    }
    Ok(())
}

/// Create the `Deadline`/`Callback` rows of one new run, best-effort per alert like the reference.
pub async fn create_for_run(
    tx: &mut Transaction<'_, Postgres>,
    dag_id: &str,
    run_pk: i32,
    dag_version_id: &str,
) -> Result<(), sqlx::Error> {
    let run = sqlx::query("select queued_at, logical_date from dag_run where id = $1")
        .bind(run_pk)
        .fetch_optional(&mut **tx)
        .await?;
    let Some(run) = run else {
        return Ok(());
    };
    let queued_at: DateTime<Utc> = run.try_get("queued_at")?;
    let logical_date: Option<DateTime<Utc>> = run.try_get("logical_date")?;
    let bundle_name: Option<String> =
        sqlx::query_scalar("select bundle_name from dag where dag_id = $1")
            .bind(dag_id)
            .fetch_optional(&mut **tx)
            .await?
            .flatten();
    let serialized_id: Option<String> =
        sqlx::query_scalar("select id::text from serialized_dag where dag_version_id = $1::uuid")
            .bind(dag_version_id)
            .fetch_optional(&mut **tx)
            .await?;
    let Some(serialized_id) = serialized_id else {
        return Ok(());
    };
    let alerts = sqlx::query(
        r#"
        select id::text as id, name, reference::text as reference, interval::text as interval,
               callback_def::text as callback_def
          from deadline_alert
         where serialized_dag_id = $1::uuid
        "#,
    )
    .bind(&serialized_id)
    .fetch_all(&mut **tx)
    .await?;
    for alert in &alerts {
        let alert_id: String = alert.try_get("id")?;
        let reference = parse_json(alert.try_get("reference")?);
        if !DAGRUN_REFERENCES.contains(&reference_name(&reference).unwrap_or("")) {
            continue;
        }
        let interval = parse_json(alert.try_get("interval")?);
        let callback = parse_json(alert.try_get("callback_def")?);
        let Some(base) = evaluate(tx, dag_id, &reference, queued_at, logical_date).await? else {
            continue;
        };
        let Some(seconds) = interval_seconds(tx, &interval).await? else {
            continue;
        };
        let Some((callback_type, fetch_method, data)) = callback_row(&callback, dag_id) else {
            continue;
        };
        let callback_id = uuid::Uuid::now_v7().to_string();
        sqlx::query(
            r#"
            insert into callback (
                id, type, fetch_method, data, bundle_name, state, output, priority_weight,
                created_at, trigger_id
            ) values ($1::uuid, $2, $3, $4, $5, 'scheduled', null, 1, now(), null)
            "#,
        )
        .bind(&callback_id)
        .bind(callback_type)
        .bind(fetch_method)
        .bind(sqlx::types::Json(json!({"__var": data, "__type": "dict"})))
        .bind(&bundle_name)
        .execute(&mut **tx)
        .await?;
        let deadline_time = base + Duration::milliseconds((seconds * 1000.0) as i64);
        sqlx::query(
            r#"
            insert into deadline (
                id, created_at, last_updated_at, dagrun_id, deadline_time, missed, callback_id,
                deadline_alert_id
            ) values ($1::uuid, now(), now(), $2, $3, false, $4::uuid, $5::uuid)
            "#,
        )
        .bind(uuid::Uuid::now_v7().to_string())
        .bind(run_pk)
        .bind(deadline_time)
        .bind(&callback_id)
        .bind(&alert_id)
        .execute(&mut **tx)
        .await?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn variable_values_follow_pythons_int() {
        assert_eq!(variable_seconds("42"), Some(42));
        assert_eq!(variable_seconds(r#""42""#), Some(42));
        assert_eq!(variable_seconds("42.9"), Some(42));
        assert_eq!(variable_seconds(r#"" 1_0 ""#), Some(10));
        assert_eq!(variable_seconds("true"), Some(1));
        assert_eq!(variable_seconds(r#""42.0""#), None);
        assert_eq!(variable_seconds("null"), None);
        assert_eq!(variable_seconds("[]"), None);
        assert_eq!(variable_seconds("hello"), None);
        assert_eq!(
            variable_interval("999999999999999999999999"),
            None,
            "a value outside timedelta's range is skipped"
        );
        assert_eq!(variable_interval("86400"), Some(86_400.0));
    }
}
