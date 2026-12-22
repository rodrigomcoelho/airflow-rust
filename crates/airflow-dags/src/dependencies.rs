//! `GET …/taskInstances/{task_id}[/{map_index}]/dependencies`.
//!
//! Sources: `core_api/routes/public/task_instances.py:365-429` (only `None`/`scheduled` are
//! evaluated, the tuple-shaped 404), `ti_deps/dependencies_deps.py:64-74`
//! (`SCHEDULER_QUEUED_DEPS`), the dependency classes' names and reasons, and
//! `serialization/definitions/dag.py:570-580` (the DAG-level running count). The route resolves
//! the public task scope natively (regions and mapped coordinates included) and calls this
//! module with the resolved region/index.

use std::io::Read;

use chrono::{DateTime, Utc};
use serde::Serialize;
use serde_json::Value;
use sqlx::{PgPool, Row};
use uuid::Uuid;

use crate::dag_list::parse_datetime;

struct Info {
    state: Option<String>,
    pool: String,
    pool_slots: i32,
    run_state: Option<String>,
    logical_date: Option<DateTime<Utc>>,
    dag_version_id: Option<String>,
    created_version_id: Option<String>,
    bundle_version: Option<String>,
    is_paused: bool,
}

async fn load(
    pool: &PgPool,
    dag_id: &str,
    run_id: &str,
    task_id: &str,
    region_id: Uuid,
    region_index: i32,
) -> Result<Option<Info>, sqlx::Error> {
    let row = sqlx::query(
        r#"
        select ti.state, ti.pool, ti.pool_slots, ti.dag_version_id::text as dag_version_id,
               dr.state as run_state, dr.logical_date,
               dr.created_dag_version_id::text as created_version_id,
               dr.bundle_version as bundle_version,
               coalesce(d.is_paused, false) as is_paused
          from task_instance ti
          join dag_run dr on dr.dag_id = ti.dag_id and dr.run_id = ti.run_id
          left join dag d on d.dag_id = ti.dag_id
         where ti.dag_id = $1 and ti.run_id = $2 and ti.task_id = $3
           and ti.region_index = $4 and ti.region_id = $5::uuid and ti.working_set
         order by ti.id limit 1
        "#,
    )
    .bind(dag_id)
    .bind(run_id)
    .bind(task_id)
    .bind(region_index)
    .bind(region_id.to_string())
    .fetch_optional(pool)
    .await?;
    let Some(row) = row else { return Ok(None) };
    Ok(Some(Info {
        state: row.try_get("state")?,
        pool: row.try_get("pool")?,
        pool_slots: row.try_get("pool_slots")?,
        run_state: row.try_get("run_state")?,
        logical_date: row.try_get("logical_date")?,
        dag_version_id: row.try_get("dag_version_id")?,
        created_version_id: row.try_get("created_version_id")?,
        bundle_version: row.try_get("bundle_version")?,
        is_paused: row.try_get("is_paused")?,
    }))
}

fn decode_serialized_row(
    data: Option<sqlx::types::Json<Value>>,
    compressed: Option<Vec<u8>>,
) -> Result<Option<Value>, String> {
    let value = if let Some(bytes) = compressed.filter(|bytes| !bytes.is_empty()) {
        let mut decoder = flate2::read::ZlibDecoder::new(bytes.as_slice());
        let mut json = Vec::new();
        decoder
            .read_to_end(&mut json)
            .map_err(|err| err.to_string())?;
        serde_json::from_slice::<Value>(&json).map_err(|err| err.to_string())?
    } else {
        match data {
            Some(sqlx::types::Json(value)) => value,
            None => return Ok(None),
        }
    };
    if value.is_null() {
        return Ok(None);
    }
    if let Value::String(text) = value {
        let parsed: Value = serde_json::from_str(&text).map_err(|err| err.to_string())?;
        return Ok((!parsed.is_null()).then_some(parsed));
    }
    Ok(Some(value))
}

async fn serialized_by_version(pool: &PgPool, version_id: &str) -> Result<Option<Value>, String> {
    let row = sqlx::query(
        "select data, data_compressed from serialized_dag where dag_version_id = $1::uuid limit 1",
    )
    .bind(version_id)
    .fetch_optional(pool)
    .await
    .map_err(|err| err.to_string())?;
    let Some(row) = row else { return Ok(None) };
    let data: Option<sqlx::types::Json<Value>> =
        row.try_get("data").map_err(|err| err.to_string())?;
    let compressed: Option<Vec<u8>> = row
        .try_get("data_compressed")
        .map_err(|err| err.to_string())?;
    decode_serialized_row(data, compressed)
}

async fn latest_version_id(pool: &PgPool, dag_id: &str) -> Result<Option<String>, sqlx::Error> {
    sqlx::query_scalar(
        "select id::text from dag_version where dag_id = $1 order by version_number desc limit 1",
    )
    .bind(dag_id)
    .fetch_optional(pool)
    .await
}

/// `DBDagBag.get_dag(ti.dag_version_id)` or `get_dag_for_run(dag_run)` (`models/dagbag.py:157-203`).
async fn dag_data(pool: &PgPool, dag_id: &str, info: &Info) -> Result<Option<Value>, String> {
    if let Some(version_id) = info.dag_version_id.as_deref() {
        return serialized_by_version(pool, version_id).await;
    }
    let version_id = if info.created_version_id.is_none()
        || info.bundle_version.as_deref().is_none_or(str::is_empty)
    {
        latest_version_id(pool, dag_id)
            .await
            .map_err(|err| err.to_string())?
    } else {
        info.created_version_id.clone()
    };
    let Some(version_id) = version_id else {
        return Ok(None);
    };
    serialized_by_version(pool, &version_id).await
}

fn date(value: Option<&Value>) -> Result<Option<DateTime<Utc>>, ()> {
    match value {
        None | Some(Value::Null) => Ok(None),
        Some(Value::String(text)) => parse_datetime(text).map(Some).ok_or(()),
        Some(Value::Number(number)) => {
            let seconds = number.as_f64().ok_or(())?;
            let whole = seconds.trunc() as i64;
            let nanos = ((seconds.fract().abs() * 1_000_000_000.0).round() as u32).min(999_999_999);
            DateTime::from_timestamp(whole, nanos).map(Some).ok_or(())
        }
        Some(Value::Object(map)) => {
            if map.get("__type").and_then(Value::as_str) == Some("datetime") {
                date(map.get("__var"))
            } else {
                Err(())
            }
        }
        Some(_) => Err(()),
    }
}

fn int_value(value: &Value) -> Option<i64> {
    match value {
        Value::Number(number) => number.as_i64().or_else(|| {
            number
                .as_f64()
                .filter(|value| value.fract() == 0.0)
                .map(|value| value as i64)
        }),
        Value::Object(map) if map.get("__type").and_then(Value::as_str).is_some() => {
            map.get("__var").and_then(int_value)
        }
        _ => None,
    }
}

fn task_int(task: &Value, field: &str) -> Result<Option<i64>, ()> {
    let mapped = task.get("_is_mapped").is_some_and(truthy);
    let value = if mapped {
        task.get("partial_kwargs")
            .and_then(Value::as_object)
            .and_then(|partial| partial.get(field))
    } else {
        task.get(field)
    };
    match value {
        None | Some(Value::Null) => Ok(None),
        Some(value) => int_value(value).map(Some).ok_or(()),
    }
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

struct DagView {
    max_active_tasks: i64,
    start_date: Option<DateTime<Utc>>,
    end_date: Option<DateTime<Utc>>,
    task_start_date: Option<DateTime<Utc>>,
    task_end_date: Option<DateTime<Utc>>,
    max_active_tis_per_dag: Option<i64>,
    max_active_tis_per_dagrun: Option<i64>,
}

/// `dag.get_task(task_id)` plus `SerializedBaseOperator.set_task_dag_references` date inheritance.
fn dag_view(data: &Value, task_id: &str) -> Result<Option<DagView>, ()> {
    let dag = data.get("dag").and_then(Value::as_object).ok_or(())?;
    let max_active_tasks = match dag.get("max_active_tasks") {
        None | Some(Value::Null) => 16,
        Some(value) => int_value(value).ok_or(())?,
    };
    let start_date = date(dag.get("start_date"))?;
    let end_date = date(dag.get("end_date"))?;
    let tasks = dag.get("tasks").and_then(Value::as_array).ok_or(())?;
    let task = tasks.iter().find_map(|task| {
        task.get("__var")
            .filter(|var| var.get("task_id").and_then(Value::as_str) == Some(task_id))
    });
    let Some(task) = task else {
        return Ok(None);
    };
    let task_start_date = date(task.get("start_date"))?.or(start_date);
    let task_end_date = date(task.get("end_date"))?.or(end_date);
    let max_active_tis_per_dag = task_int(task, "max_active_tis_per_dag")?;
    let max_active_tis_per_dagrun = task_int(task, "max_active_tis_per_dagrun")?;
    Ok(Some(DagView {
        max_active_tasks,
        start_date,
        end_date,
        task_start_date,
        task_end_date,
        max_active_tis_per_dag,
        max_active_tis_per_dagrun,
    }))
}

struct PoolRow {
    slots: i32,
    include_deferred: bool,
    team_name: Option<String>,
}

async fn pool_row(pool: &PgPool, name: &str) -> Result<Option<PoolRow>, sqlx::Error> {
    let row =
        sqlx::query("select slots, include_deferred, team_name from slot_pool where pool = $1")
            .bind(name)
            .fetch_optional(pool)
            .await?;
    let Some(row) = row else { return Ok(None) };
    Ok(Some(PoolRow {
        slots: row.try_get("slots")?,
        include_deferred: row.try_get("include_deferred")?,
        team_name: row.try_get("team_name")?,
    }))
}

async fn dag_team(pool: &PgPool, dag_id: &str) -> Result<Option<String>, sqlx::Error> {
    sqlx::query_scalar(
        "select t.name from dag d \
           join dag_bundle_team bt on bt.dag_bundle_name = d.bundle_name \
           join team t on t.name = bt.team_name \
          where d.dag_id = $1 limit 1",
    )
    .bind(dag_id)
    .fetch_optional(pool)
    .await
}

#[derive(Debug, Serialize)]
pub struct Dependency {
    pub name: &'static str,
    pub reason: String,
}

#[derive(Debug, Serialize)]
pub struct Collection {
    pub dependencies: Vec<Dependency>,
}

impl Collection {
    pub fn to_json(&self) -> String {
        serde_json::to_string(self).expect("TaskDependencyCollection always serialises")
    }
}

pub fn missing(dag_id: &str, run_id: &str, task_id: &str, map_index: i32) -> String {
    serde_json::json!({
        "detail": [format!(
            "The Task Instance with dag_id: `{dag_id}`, run_id: `{run_id}`, task_id: `{task_id}` and map_index: `{map_index}` was not found"
        )]
    })
    .to_string()
}

fn isoformat(value: DateTime<Utc>) -> String {
    crate::dags_write::python_isoformat(value)
}

async fn compute(
    pool: &PgPool,
    info: &Info,
    dag: &DagView,
    dag_id: &str,
    task_id: &str,
    run_id: &str,
) -> Result<Collection, String> {
    let mut dependencies = Vec::new();
    if info.state.as_deref() != Some("scheduled") {
        let state = info.state.clone().unwrap_or_else(|| "None".to_string());
        dependencies.push(Dependency {
            name: "Task Instance State",
            reason: format!("Task is in the '{state}' state."),
        });
    }

    let running: i64 = sqlx::query_scalar(
        "select count(*) from task_instance where dag_id = $1 and state = 'running' and working_set",
    )
    .bind(dag_id)
    .fetch_one(pool)
    .await
    .map_err(|err| err.to_string())?;
    if running >= dag.max_active_tasks {
        dependencies.push(Dependency {
            name: "Task Instance Slots Available",
            reason: format!(
                "The maximum number of running tasks ({}) for this task's DAG '{dag_id}' has been reached.",
                dag.max_active_tasks
            ),
        });
    }

    if dag.max_active_tis_per_dag.is_some() || dag.max_active_tis_per_dagrun.is_some() {
        let states = vec![
            "running".to_string(),
            "deferred".to_string(),
            "awaiting_input".to_string(),
        ];
        let mut failed = false;
        if let Some(limit) = dag.max_active_tis_per_dag {
            let count: i64 = sqlx::query_scalar(
                "select count(*) from task_instance \
                  where dag_id = $1 and task_id = $2 and working_set and state = any($3)",
            )
            .bind(dag_id)
            .bind(task_id)
            .bind(&states)
            .fetch_one(pool)
            .await
            .map_err(|err| err.to_string())?;
            if count >= limit {
                dependencies.push(Dependency {
                    name: "Task Concurrency",
                    reason: "The max task concurrency has been reached.".into(),
                });
                failed = true;
            }
        }
        if !failed && let Some(limit) = dag.max_active_tis_per_dagrun {
            let count: i64 = sqlx::query_scalar(
                "select count(*) from task_instance \
                  where dag_id = $1 and task_id = $2 and run_id = $3 and working_set \
                    and state = any($4)",
            )
            .bind(dag_id)
            .bind(task_id)
            .bind(run_id)
            .bind(&states)
            .fetch_one(pool)
            .await
            .map_err(|err| err.to_string())?;
            if count >= limit {
                dependencies.push(Dependency {
                    name: "Task Concurrency",
                    reason: "The max task concurrency per run has been reached.".into(),
                });
            }
        }
    }

    if let Some(pool_row) = pool_row(pool, &info.pool)
        .await
        .map_err(|err| err.to_string())?
    {
        let mut team_mismatch = false;
        if let Some(team_name) = &pool_row.team_name {
            if !airflow_config::multi_team() {
                return Err(
                    "Multi-team mode is not configured in the Airflow environment but the pool the task is using belongs to a team"
                        .to_string(),
                );
            }
            let dag_team = dag_team(pool, dag_id)
                .await
                .map_err(|err| err.to_string())?;
            if dag_team.as_deref() != Some(team_name.as_str()) {
                dependencies.push(Dependency {
                    name: "Pool Slots Available",
                    reason: format!(
                        "Pool '{}' is assigned to team '{}' but task's DAG belongs to team '{}'",
                        info.pool,
                        team_name,
                        dag_team.as_deref().unwrap_or("None")
                    ),
                });
                team_mismatch = true;
            }
        }
        if !team_mismatch && pool_row.slots != -1 {
            let mut states = vec!["running".to_string(), "queued".to_string()];
            if pool_row.include_deferred {
                states.push("deferred".to_string());
            }
            let occupied: i64 = sqlx::query_scalar(
                "select coalesce(sum(pool_slots), 0)::bigint from task_instance \
                 where pool = $1 and state = any($2) and working_set",
            )
            .bind(&info.pool)
            .bind(&states)
            .fetch_one(pool)
            .await
            .map_err(|err| err.to_string())?;
            let occupied_state = info
                .state
                .as_deref()
                .is_some_and(|state| states.iter().any(|known| known == state));
            let open = if occupied_state {
                pool_row.slots - occupied as i32 + info.pool_slots
            } else {
                pool_row.slots - occupied as i32
            };
            if open < info.pool_slots {
                dependencies.push(Dependency {
                    name: "Pool Slots Available",
                    reason: format!(
                        "Not scheduling since there are {open} open slots in pool {} and require {} pool slots",
                        info.pool, info.pool_slots
                    ),
                });
            }
        }
    } else {
        dependencies.push(Dependency {
            name: "Pool Slots Available",
            reason: format!(
                "Tasks using non-existent pool '{}' will not be scheduled",
                info.pool
            ),
        });
    }

    if info.run_state.as_deref() != Some("running") {
        let state = info.run_state.clone().unwrap_or_else(|| "None".to_string());
        dependencies.push(Dependency {
            name: "Dagrun Running",
            reason: format!(
                "Task instance's dagrun was not in the 'running' state but in the state '{state}'."
            ),
        });
    }
    if info.is_paused {
        dependencies.push(Dependency {
            name: "Dag Not Paused",
            reason: format!("Task's DAG '{dag_id}' is paused."),
        });
    }
    if let Some(logical_date) = info.logical_date {
        let now = Utc::now();
        if logical_date > now {
            dependencies.push(Dependency {
                name: "Logical Date",
                reason: format!(
                    "Logical date {} is in the future (the current date is {}).",
                    isoformat(logical_date),
                    isoformat(now)
                ),
            });
        }
        if let Some(task_end) = dag.task_end_date
            && logical_date > task_end
        {
            dependencies.push(Dependency {
                name: "Logical Date",
                reason: format!(
                    "The logical date is {} but this is after the task's end date {}.",
                    isoformat(logical_date),
                    isoformat(task_end)
                ),
            });
        }
        if let Some(end_date) = dag.end_date
            && logical_date > end_date
        {
            dependencies.push(Dependency {
                name: "Logical Date",
                reason: format!(
                    "The logical date is {} but this is after the task's DAG's end date {}.",
                    isoformat(logical_date),
                    isoformat(end_date)
                ),
            });
        }
        if let Some(task_start) = dag.task_start_date
            && logical_date < task_start
        {
            dependencies.push(Dependency {
                name: "Logical Date",
                reason: format!(
                    "The logical date is {} but this is before the task's start date {}.",
                    isoformat(logical_date),
                    isoformat(task_start)
                ),
            });
        }
        if let Some(start_date) = dag.start_date
            && logical_date < start_date
        {
            dependencies.push(Dependency {
                name: "Logical Date",
                reason: format!(
                    "The logical date is {} but this is before the task's DAG's start date {}.",
                    isoformat(logical_date),
                    isoformat(start_date)
                ),
            });
        }
    }
    dependencies.sort_by_key(|dependency| dependency.name);
    Ok(Collection { dependencies })
}

/// The route's body; `None` when the TI does not exist.
pub async fn read(
    dag_id: &str,
    run_id: &str,
    task_id: &str,
    region_index: i32,
    region_id: Option<Uuid>,
) -> Result<Option<Collection>, String> {
    let pool = crate::task_state_store::db().await?;
    let region_id = region_id.unwrap_or(Uuid::nil());
    let info = load(pool, dag_id, run_id, task_id, region_id, region_index)
        .await
        .map_err(|err| err.to_string())?;
    let Some(info) = info else { return Ok(None) };
    if !matches!(info.state.as_deref(), None | Some("scheduled")) {
        return Ok(Some(Collection {
            dependencies: Vec::new(),
        }));
    }
    let Some(data) = dag_data(pool, dag_id, &info).await? else {
        return Ok(Some(Collection {
            dependencies: Vec::new(),
        }));
    };
    let Some(dag) = dag_view(&data, task_id).map_err(|()| "unsupported Dag shape".to_string())?
    else {
        return Ok(Some(Collection {
            dependencies: Vec::new(),
        }));
    };
    compute(pool, &info, &dag, dag_id, task_id, run_id)
        .await
        .map(Some)
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn a_task_without_the_optional_fields_is_supported_shape() {
        let data = json!({
            "dag": {
                "max_active_tasks": 16,
                "start_date": 1767225600.0,
                "tasks": [{"__var": {"task_id": "bash"}}],
            }
        });
        let view = dag_view(&data, "bash").expect("supported").expect("task");
        assert_eq!(view.max_active_tasks, 16);
        assert_eq!(view.start_date.unwrap().timestamp(), 1767225600);
        assert_eq!(view.task_start_date, view.start_date);
        assert_eq!(view.task_end_date, None);
    }

    #[test]
    fn dates_and_concurrency_shapes_are_decoded() {
        let data = json!({
            "dag": {
                "max_active_tasks": 16,
                "start_date": {"__type": "datetime", "__var": 1767225600.0},
                "end_date": 1798761600.0,
                "tasks": [{
                    "__var": {
                        "task_id": "bash",
                        "end_date": "2027-01-01T00:00:00+00:00",
                        "max_active_tis_per_dag": {"__type": "int", "__var": 2},
                        "max_active_tis_per_dagrun": 1,
                    }
                }],
            }
        });
        let view = dag_view(&data, "bash").expect("supported").expect("task");
        assert_eq!(view.end_date.unwrap().timestamp(), 1798761600);
        assert_eq!(view.task_end_date.unwrap().timestamp(), 1798761600);
        assert_eq!(view.max_active_tis_per_dag, Some(2));
        assert_eq!(view.max_active_tis_per_dagrun, Some(1));
    }

    #[test]
    fn mapped_concurrency_lives_in_partial_kwargs() {
        let data = json!({
            "dag": {
                "max_active_tasks": 16,
                "tasks": [{"__var": {
                    "task_id": "bash",
                    "_is_mapped": true,
                    "partial_kwargs": {
                        "max_active_tis_per_dag": 3,
                        "max_active_tis_per_dagrun": 2,
                    },
                }}],
            }
        });
        let view = dag_view(&data, "bash").expect("supported").expect("task");
        assert_eq!(view.max_active_tis_per_dag, Some(3));
        assert_eq!(view.max_active_tis_per_dagrun, Some(2));
    }

    #[test]
    fn a_missing_task_is_empty_not_an_error() {
        let data = json!({"dag": {"max_active_tasks": 16, "tasks": []}});
        assert!(dag_view(&data, "bash").expect("valid").is_none());
    }

    #[test]
    fn the_missing_ti_body_is_a_tuple() {
        let body = missing("d", "r", "t", -1);
        assert!(body.starts_with(r#"{"detail":["#));
    }

    #[test]
    fn epoch_and_iso_dates_parse() {
        assert_eq!(
            date(Some(&json!(1767225600.0)))
                .unwrap()
                .unwrap()
                .timestamp(),
            1767225600
        );
        assert_eq!(
            date(Some(&json!("2026-01-01T00:00:00+00:00")))
                .unwrap()
                .unwrap()
                .timestamp(),
            1767225600
        );
        assert!(date(None).unwrap().is_none());
    }
}
