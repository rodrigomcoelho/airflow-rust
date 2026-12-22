//! `POST /api/v2/backfills` and `POST /api/v2/backfills/dry_run`.
//!
//! Source: `routes/public/backfills.py:280-405`, `models/backfill.py:298-410,664-790` and
//! `serialization/definitions/dag.py:505-560`. The native engine answers the common create: the
//! default `reprocess_behavior="none"`, no `dag_run_conf`, no drain, a non-partitioned timetable and
//! a body the pydantic model accepts. The route sends the rest to the proxy.

use chrono::{DateTime, SecondsFormat, Utc};
use serde::Serialize;
use serde_json::{Map, Value, json};
use sqlx::{PgPool, Row};
use uuid::Uuid;

use crate::backfills::backfill_row;

#[derive(Debug)]
pub enum BackfillError {
    BadRequest(String),
    Unprocessable(String),
    NotFound(String),
    Conflict(String),
    /// A stored shape outside the native engine (or the proxy-only body fields).
    Unsupported,
    Internal(String),
}

impl BackfillError {
    pub fn status(&self) -> u16 {
        match self {
            BackfillError::BadRequest(_) => 400,
            BackfillError::Unprocessable(_) => 422,
            BackfillError::NotFound(_) => 404,
            BackfillError::Conflict(_) => 409,
            BackfillError::Unsupported => 501,
            BackfillError::Internal(_) => 500,
        }
    }

    pub fn body(&self) -> String {
        match self {
            BackfillError::Unsupported => {
                r#"{"detail":"the native backfill create does not cover this request"}"#.to_string()
            }
            BackfillError::BadRequest(detail)
            | BackfillError::Unprocessable(detail)
            | BackfillError::NotFound(detail)
            | BackfillError::Conflict(detail)
            | BackfillError::Internal(detail) => json!({"detail": detail}).to_string(),
        }
    }
}

fn internal(error: sqlx::Error) -> BackfillError {
    BackfillError::Internal(error.to_string())
}

#[derive(Debug)]
pub struct CreateBody {
    pub dag_id: String,
    pub from_date: DateTime<Utc>,
    pub to_date: DateTime<Utc>,
    pub run_backwards: bool,
    pub max_active_runs: i32,
}

/// The body shapes this engine answers; `None` means the route proxies. Invalid bodies are proxied
/// too, so the reference keeps answering their exact 422s.
pub fn parse_supported(bytes: &[u8]) -> Option<CreateBody> {
    let Value::Object(body) = serde_json::from_slice(bytes).ok()? else {
        return None;
    };
    const ALLOWED: [&str; 9] = [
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
    if body.keys().any(|key| !ALLOWED.contains(&key.as_str())) {
        return None;
    }
    let dag_id = body.get("dag_id")?.as_str()?.to_string();
    let from_date = parse_datetime(body.get("from_date")?)?;
    let to_date = parse_datetime(body.get("to_date")?)?;
    let run_backwards = match body.get("run_backwards") {
        None => false,
        Some(Value::Bool(value)) => *value,
        Some(_) => return None,
    };
    // Proxy-only fields: the default shapes are the ones the native engine writes.
    match body.get("dag_run_conf") {
        None | Some(Value::Null) => {}
        Some(_) => return None,
    }
    match body.get("reprocess_behavior") {
        None => {}
        Some(Value::String(value)) if value == "none" => {}
        Some(_) => return None,
    }
    let max_active_runs = match body.get("max_active_runs") {
        None => 10,
        Some(Value::Number(number)) => {
            let value = number.as_i64()?;
            if value < 1 || value > i32::MAX as i64 {
                return None;
            }
            value as i32
        }
        Some(_) => return None,
    };
    match body.get("run_on_latest_version") {
        None | Some(Value::Null) | Some(Value::Bool(_)) => {}
        Some(_) => return None,
    }
    match body.get("drain_dag") {
        None | Some(Value::Bool(false)) => {}
        Some(_) => return None,
    }
    Some(CreateBody {
        dag_id,
        from_date,
        to_date,
        run_backwards,
        max_active_runs,
    })
}

fn parse_datetime(value: &Value) -> Option<DateTime<Utc>> {
    let text = value.as_str()?;
    chrono::DateTime::parse_from_rfc3339(text)
        .ok()
        .map(|value| value.with_timezone(&Utc))
}

struct Dag {
    data: Value,
    dag_version_id: String,
    allowed_run_types: Option<Value>,
}

async fn load_dag(pool: &PgPool, dag_id: &str) -> Result<Dag, BackfillError> {
    let row = sqlx::query(
        r#"
        select d.allowed_run_types::text as allowed_run_types, s.data, v.id::text as dag_version_id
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
    let Some(data) = data else {
        // Only the compressed column carries the payload: the proxy decompresses it.
        return Err(BackfillError::Unsupported);
    };
    let allowed_run_types = row
        .try_get::<Option<String>, _>("allowed_run_types")
        .map_err(internal)?
        .map(|text| serde_json::from_str(&text).map_err(|_| BackfillError::Unsupported))
        .transpose()?;
    Ok(Dag {
        data: data.0,
        dag_version_id: row.try_get("dag_version_id").map_err(internal)?,
        allowed_run_types,
    })
}

fn dag_object(dag: &Dag) -> Result<&Map<String, Value>, BackfillError> {
    dag.data
        .get("dag")
        .and_then(Value::as_object)
        .ok_or(BackfillError::Unsupported)
}

fn timetable(dag: &Dag) -> Result<airflow_timetable::Timetable, BackfillError> {
    let dag = dag_object(dag)?;
    let serialized = dag.get("timetable").ok_or(BackfillError::Unsupported)?;
    let timetable =
        airflow_timetable::from_serialized(serialized).map_err(|_| BackfillError::Unsupported)?;
    // The native backfill engine still covers only the time-based timetables it was written for;
    // partitioned/asset/event/custom schedules stay on the proxy path.
    if !matches!(
        timetable,
        airflow_timetable::Timetable::Null
            | airflow_timetable::Timetable::Once
            | airflow_timetable::Timetable::Continuous
            | airflow_timetable::Timetable::CronTrigger { .. }
            | airflow_timetable::Timetable::CronDataInterval { .. }
            | airflow_timetable::Timetable::DeltaTrigger { .. }
            | airflow_timetable::Timetable::DeltaDataInterval { .. }
    ) {
        return Err(BackfillError::Unsupported);
    }
    Ok(timetable)
}

fn allowed_run_types(dag: &Dag, dag_id: &str) -> Result<(), BackfillError> {
    let Some(types) = &dag.allowed_run_types else {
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

fn depends_on_past(dag: &Dag) -> bool {
    dag.data
        .get("dag")
        .and_then(|dag| dag.get("tasks"))
        .and_then(Value::as_array)
        .is_some_and(|tasks| {
            tasks.iter().any(|task| {
                task.get("__var")
                    .and_then(|task| task.get("depends_on_past"))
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
        return Err(BackfillError::Unprocessable(
            "Dag has tasks for which depends_on_past=True. You must set reprocess behavior to \
             reprocess completed or reprocess failed."
                .to_string(),
        ));
    }
    Ok(())
}

fn infos(
    timetable: &airflow_timetable::Timetable,
    body: &CreateBody,
) -> Result<Vec<airflow_timetable::RunInfo>, BackfillError> {
    if !timetable.periodic() {
        return Err(BackfillError::Unprocessable(format!(
            "{} has a non-periodic schedule that does not support backfills",
            body.dag_id
        )));
    }
    let now = Utc::now();
    let mut infos = timetable
        .run_infos_between(body.from_date, body.to_date)
        .map_err(|_| BackfillError::Unsupported)?;
    infos.retain(|info| info.data_interval_end.is_some_and(|end| end < now));
    if infos.is_empty() {
        return Err(BackfillError::Unprocessable(format!(
            "No runs to create for Dag {} in the range [{}, {}]",
            body.dag_id,
            python_str(&body.from_date),
            python_str(&body.to_date)
        )));
    }
    if body.run_backwards {
        infos.reverse();
    }
    Ok(infos)
}

/// `DagRun.generate_run_id(DagRunType.BACKFILL_JOB, ...)`: `backfill__<run_after.isoformat()>`.
fn run_id(info: &airflow_timetable::RunInfo) -> String {
    format!("backfill__{}", python_iso(&info.run_after))
}

/// `_get_dag_run_no_create_reason` for `ReprocessBehavior.NONE`.
fn no_create_reason(state: Option<&str>) -> &'static str {
    match state {
        Some("success") | Some("failed") => "already exists",
        _ => "in flight",
    }
}

async fn latest_run_state(
    pool: &PgPool,
    dag_id: &str,
    logical_date: DateTime<Utc>,
) -> Result<Option<String>, sqlx::Error> {
    sqlx::query_scalar(
        "select state from dag_run \
         where dag_id = $1 and logical_date = $2 \
         order by (start_date is null), start_date desc limit 1",
    )
    .bind(dag_id)
    .bind(logical_date)
    .fetch_optional(pool)
    .await
}

fn carrier() -> Value {
    let trace = Uuid::new_v4().simple().to_string();
    let span = Uuid::new_v4().simple().to_string();
    json!({"traceparent": format!("00-{trace}-{}-00", &span[..16])})
}

async fn insert_run(
    tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    dag: &Dag,
    body: &CreateBody,
    info: &airflow_timetable::RunInfo,
    backfill_id: i32,
    user_name: &str,
) -> Result<i32, sqlx::Error> {
    let run_id = run_id(info);
    let carrier =
        json!({"__var": {"traceparent": carrier()["traceparent"].clone()}, "__type": "dict"});
    sqlx::query_scalar(
        r#"
        insert into dag_run (
            dag_id, queued_at, logical_date, state, run_id, run_type, triggered_by,
            triggering_user_name, conf, data_interval_start, data_interval_end, run_after,
            created_at, updated_at, clear_number, backfill_id, bundle_version, context_carrier,
            created_dag_version_id, partition_key, log_template_id
        ) values (
            $1, now(), $2, 'queued', $3, 'backfill', 'BACKFILL', $4, '{}'::json, $5, $6, $7,
            now(), now(), 0, $8, null, $9, $10::uuid, null,
            (select coalesce(max(id), 0) from log_template)
        )
        returning id
        "#,
    )
    .bind(&body.dag_id)
    .bind(info.logical_date)
    .bind(&run_id)
    .bind(user_name)
    .bind(info.data_interval_start)
    .bind(info.data_interval_end)
    .bind(info.run_after)
    .bind(backfill_id)
    .bind(&carrier)
    .bind(&dag.dag_version_id)
    .fetch_one(&mut **tx)
    .await
}

async fn insert_association(
    tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    backfill_id: i32,
    dag_run_id: Option<i32>,
    info: &airflow_timetable::RunInfo,
    sort_ordinal: i32,
    exception_reason: Option<&str>,
) -> Result<(), sqlx::Error> {
    sqlx::query(
        "insert into backfill_dag_run \
         (backfill_id, dag_run_id, exception_reason, logical_date, partition_key, sort_ordinal) \
         values ($1, $2, $3, $4, null, $5)",
    )
    .bind(backfill_id)
    .bind(dag_run_id)
    .bind(exception_reason)
    .bind(info.logical_date)
    .bind(sort_ordinal)
    .execute(&mut **tx)
    .await
    .map(|_| ())
}

/// Create the backfill and its queued Runs. `BackfillDagRun` rows keep the existing runs the
/// `"none"` behavior refuses to reprocess (`exception_reason`).
pub async fn create(body: &CreateBody, user_name: &str) -> Result<String, BackfillError> {
    let pool = airflow_db::pool()
        .await
        .ok_or_else(|| BackfillError::Internal("database unavailable".to_string()))?;
    let dag = load_dag(pool, &body.dag_id).await?;
    let timetable = timetable(&dag)?;
    allowed_run_types(&dag, &body.dag_id)?;
    if !timetable.periodic() {
        return Err(BackfillError::Unprocessable(format!(
            "{} has a non-periodic schedule that does not support backfills",
            body.dag_id
        )));
    }
    let active: i64 = sqlx::query_scalar(
        "select count(*) from backfill where dag_id = $1 and completed_at is null",
    )
    .bind(&body.dag_id)
    .fetch_one(pool)
    .await
    .map_err(internal)?;
    if active > 0 {
        return Err(BackfillError::Conflict(format!(
            "There is already a running backfill for dag {}",
            body.dag_id
        )));
    }
    validate(&dag, body)?;
    let infos = infos(&timetable, body)?;

    let backfill_id: i32 = sqlx::query_scalar(
        r#"
        insert into backfill (
            dag_id, from_date, to_date, dag_run_conf, is_paused, reprocess_behavior,
            max_active_runs, created_at, completed_at, updated_at, triggering_user_name
        ) values ($1, $2, $3, $4, false, 'none', $5, now(), null, now(), $6)
        returning id
        "#,
    )
    .bind(&body.dag_id)
    .bind(body.from_date)
    .bind(body.to_date)
    .bind(sqlx::types::Json(Value::Null))
    .bind(body.max_active_runs)
    .bind(user_name)
    .fetch_one(pool)
    .await
    .map_err(internal)?;

    let mut tx = pool.begin().await.map_err(internal)?;
    for (index, info) in infos.iter().enumerate() {
        let sort_ordinal = index as i32 + 1;
        let logical_date = info.logical_date.ok_or(BackfillError::Unsupported)?;
        let state = latest_run_state(pool, &body.dag_id, logical_date)
            .await
            .map_err(internal)?;
        if state.is_some() {
            let reason = no_create_reason(state.as_deref());
            insert_association(&mut tx, backfill_id, None, info, sort_ordinal, Some(reason))
                .await
                .map_err(internal)?;
            continue;
        }
        let run_pk = insert_run(&mut tx, &dag, body, info, backfill_id, user_name)
            .await
            .map_err(internal)?;
        airflow_dags::deadlines::create_for_run(&mut tx, &body.dag_id, run_pk, &dag.dag_version_id)
            .await
            .map_err(internal)?;
        let carrier = carrier();
        airflow_dags::dags_write::create_task_instances(
            &mut tx,
            &body.dag_id,
            &run_id(info),
            &dag.dag_version_id,
            &dag.data,
            Some(logical_date),
            &carrier,
        )
        .await
        .map_err(|err| match err {
            airflow_dags::CreateTaskInstancesError::Database(err) => internal(err),
            airflow_dags::CreateTaskInstancesError::ExecutorConfig(_) => BackfillError::Unsupported,
        })?;
        insert_association(&mut tx, backfill_id, Some(run_pk), info, sort_ordinal, None)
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
    logical_date: String,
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
    let pool = airflow_db::pool()
        .await
        .ok_or_else(|| BackfillError::Internal("database unavailable".to_string()))?;
    let dag = load_dag(pool, &body.dag_id).await?;
    let timetable = timetable(&dag)?;
    allowed_run_types(&dag, &body.dag_id)?;
    if !timetable.periodic() {
        return Err(BackfillError::Unprocessable(format!(
            "{} has a non-periodic schedule that does not support backfills",
            body.dag_id
        )));
    }
    validate(&dag, body)?;
    let infos = infos(&timetable, body)?;
    let mut rows = Vec::new();
    for info in &infos {
        let logical_date = info.logical_date.ok_or(BackfillError::Unsupported)?;
        if latest_run_state(pool, &body.dag_id, logical_date)
            .await
            .map_err(internal)?
            .is_none()
        {
            rows.push(DryRunRow {
                logical_date: python_iso_z(&logical_date),
                partition_key: None,
                partition_date: None,
            });
        }
    }
    let total = rows.len() as i64;
    Ok(serde_json::to_string(&DryRunCollection {
        backfills: rows,
        total_entries: total,
    })
    .expect("the dry run always serialises"))
}

/// Python `datetime.isoformat()` for a UTC datetime (`+00:00`).
fn python_iso(value: &DateTime<Utc>) -> String {
    let base = value.format("%Y-%m-%dT%H:%M:%S").to_string();
    let micros = value.timestamp_subsec_micros();
    if micros == 0 {
        format!("{base}+00:00")
    } else {
        format!(
            "{base}.{}+00:00",
            format!("{micros:06}").trim_end_matches('0')
        )
    }
}

/// Python `str(datetime)` for a UTC datetime (`space`, `+00:00`).
fn python_str(value: &DateTime<Utc>) -> String {
    let base = value.format("%Y-%m-%d %H:%M:%S").to_string();
    let micros = value.timestamp_subsec_micros();
    if micros == 0 {
        format!("{base}+00:00")
    } else {
        format!(
            "{base}.{}+00:00",
            format!("{micros:06}").trim_end_matches('0')
        )
    }
}

fn python_iso_z(value: &DateTime<Utc>) -> String {
    let base = value.to_rfc3339_opts(SecondsFormat::Micros, true);
    base.replace(".000000Z", "Z")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_supported_body_is_the_common_create() {
        let body = parse_supported(
            br#"{"dag_id":"d","from_date":"2026-11-01T00:00:00Z","to_date":"2026-11-04T00:00:00Z"}"#,
        )
        .expect("default body");
        assert_eq!(body.max_active_runs, 10);
        assert!(!body.run_backwards);
    }

    #[test]
    fn proxy_only_shapes_are_left_to_the_proxy() {
        assert!(
            parse_supported(
                br#"{"dag_id":"d","from_date":"2026-11-01T00:00:00Z","to_date":"2026-11-04T00:00:00Z","reprocess_behavior":"failed"}"#
            )
            .is_none()
        );
        assert!(
            parse_supported(
                br#"{"dag_id":"d","from_date":"2026-11-01T00:00:00Z","to_date":"2026-11-04T00:00:00Z","dag_run_conf":{"x":1}}"#
            )
            .is_none()
        );
        assert!(
            parse_supported(
                br#"{"dag_id":"d","from_date":"2026-11-01T00:00:00Z","to_date":"2026-11-04T00:00:00Z","drain_dag":true}"#
            )
            .is_none()
        );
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
