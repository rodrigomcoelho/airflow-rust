//! `GET …/taskInstances/{task_id}[/{map_index}]/dependencies`.
//!
//! Sources: `core_api/routes/public/task_instances.py:365-429` (only `None`/`scheduled` are
//! evaluated, the tuple-shaped 404), `ti_deps/dependencies_deps.py:64-74`
//! (`SCHEDULER_QUEUED_DEPS`), the dependency classes' names and reasons, and
//! `serialization/definitions/dag.py:570-580` (the DAG-level running count).
//!
//! The glue asks [`supported`] first and proxies the shapes this port does not model: dynamic
//! regions, future logical dates (the reason prints the current time), task-level
//! `max_active_tis_per_dag*`, task/DAG `end_date`, a pool assigned to a team, and a Dag version
//! that is not in `serialized_dag` (ADR-074).

use chrono::{DateTime, Utc};
use serde::Serialize;
use serde_json::Value;
use sqlx::{PgPool, Row};
use uuid::Uuid;

use crate::dag_list::parse_datetime;

const SENTINEL: &str = "00000000-0000-0000-0000-000000000000";

#[derive(Debug, Clone)]
struct Info {
    state: Option<String>,
    pool: String,
    pool_slots: i32,
    run_state: Option<String>,
    logical_date: Option<DateTime<Utc>>,
    dag_version_id: Option<String>,
    created_version_id: Option<String>,
    region_id: String,
    is_paused: bool,
}

/// Without a region, `-1` is the sentinel region's row and a mapped index is taken from any region.
fn region_filter(map_index: i32, region_id: Option<Uuid>) -> Option<Uuid> {
    region_id.or_else(|| (map_index == -1).then(Uuid::nil))
}

async fn load(
    pool: &PgPool,
    dag_id: &str,
    run_id: &str,
    task_id: &str,
    map_index: i32,
    region_id: Option<Uuid>,
) -> Result<Option<Info>, sqlx::Error> {
    let row = sqlx::query(
        r#"
        select ti.state, ti.pool, ti.pool_slots, ti.dag_version_id::text as dag_version_id,
               dr.state as run_state, dr.logical_date, dr.created_dag_version_id::text as created_version_id,
               ti.region_id::text as region_id,
               d.is_paused
          from task_instance ti
          join dag_run dr on dr.dag_id = ti.dag_id and dr.run_id = ti.run_id
          join dag d on d.dag_id = ti.dag_id
         where ti.dag_id = $1 and ti.run_id = $2 and ti.task_id = $3
           and ti.region_index = $4 and ti.working_set
           and ($5::uuid is null or ti.region_id = $5::uuid)
         order by ti.id limit 1
        "#,
    )
    .bind(dag_id)
    .bind(run_id)
    .bind(task_id)
    .bind(map_index)
    .bind(region_filter(map_index, region_id).map(|id| id.to_string()))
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
        region_id: row.try_get("region_id")?,
        is_paused: row.try_get("is_paused")?,
    }))
}

/// The pinned Dag definition, or the latest one when the run has no created version.
async fn serialized(
    pool: &PgPool,
    dag_id: &str,
    version_id: Option<&str>,
) -> Result<Option<Value>, sqlx::Error> {
    if let Some(version_id) = version_id {
        let data: Option<Value> = sqlx::query_scalar(
            "select data from serialized_dag where dag_version_id = $1::uuid limit 1",
        )
        .bind(version_id)
        .fetch_optional(pool)
        .await?;
        if data.is_some() {
            return Ok(data);
        }
    }
    sqlx::query_scalar("select data from serialized_dag where dag_id = $1 order by id desc limit 1")
        .bind(dag_id)
        .fetch_optional(pool)
        .await
}

fn date(value: Option<&Value>) -> Result<Option<DateTime<Utc>>, ()> {
    match value {
        None | Some(Value::Null) => Ok(None),
        Some(Value::String(text)) => parse_datetime(text).map(Some).ok_or(()),
        Some(Value::Number(number)) => {
            let seconds = number.as_f64().ok_or(())?;
            DateTime::from_timestamp(seconds.trunc() as i64, (seconds.fract().abs() * 1e9) as u32)
                .map(Some)
                .ok_or(())
        }
        Some(_) => Err(()),
    }
}

struct DagView {
    max_active_tasks: i64,
    start_date: Option<DateTime<Utc>>,
    task_start_date: Option<DateTime<Utc>>,
}

/// The fields `SCHEDULER_QUEUED_DEPS` reads; `Err` means the shape is declined (end dates or
/// task-level concurrency are set).
fn dag_view(data: &Value, task_id: &str) -> Result<Option<DagView>, ()> {
    let dag = data.get("dag").ok_or(())?;
    let max_active_tasks = dag
        .get("max_active_tasks")
        .and_then(Value::as_i64)
        .ok_or(())?;
    let start_date = date(dag.get("start_date"))?;
    if date(dag.get("end_date"))?.is_some() {
        return Err(());
    }
    let tasks = dag.get("tasks").and_then(Value::as_array).ok_or(())?;
    let task = tasks.iter().find_map(|task| {
        task.get("__var")
            .filter(|var| var.get("task_id").and_then(Value::as_str) == Some(task_id))
    });
    let Some(task) = task else { return Ok(None) };
    // `dag.get_task()` gives a task without its own start_date the DAG's start_date.
    let task_start_date = date(task.get("start_date"))?.or(start_date);
    if date(task.get("end_date"))?.is_some()
        || task
            .get("max_active_tis_per_dag")
            .is_some_and(|value| !value.is_null())
        || task
            .get("max_active_tis_per_dagrun")
            .is_some_and(|value| !value.is_null())
    {
        return Err(());
    }
    Ok(Some(DagView {
        max_active_tasks,
        start_date,
        task_start_date,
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

/// Whether the route glue may answer natively.
pub async fn supported(
    dag_id: &str,
    run_id: &str,
    task_id: &str,
    map_index: i32,
    query: &str,
) -> bool {
    if crate::logs::has_scope_param(query) {
        return false;
    }
    let Ok(pool) = crate::task_state_store::db().await else {
        return false;
    };
    let info = match load(pool, dag_id, run_id, task_id, map_index, None).await {
        Ok(Some(info)) => info,
        Ok(None) => return true,
        Err(_) => return false,
    };
    if info.region_id != SENTINEL {
        return false;
    }
    if !matches!(info.state.as_deref(), None | Some("scheduled")) {
        return true;
    }
    if info.logical_date.is_some_and(|when| when > Utc::now()) {
        return false;
    }
    if let Ok(Some(pool_row)) = pool_row(pool, &info.pool).await
        && pool_row.team_name.is_some()
    {
        return false;
    }
    let version = info
        .dag_version_id
        .as_deref()
        .or(info.created_version_id.as_deref());
    let Ok(Some(data)) = serialized(pool, dag_id, version).await else {
        return false;
    };
    matches!(dag_view(&data, task_id), Ok(Some(_)))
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
) -> Result<Collection, sqlx::Error> {
    let mut dependencies = Vec::new();
    if info.state.as_deref() != Some("scheduled") {
        let state = info.state.clone().unwrap_or_else(|| "None".to_string());
        dependencies.push(Dependency {
            name: "Task Instance State",
            reason: format!("Task is in the '{state}' state."),
        });
    }

    let running: i64 = sqlx::query_scalar(
        "select count(*) from task_instance where dag_id = $1 and state = 'running'",
    )
    .bind(dag_id)
    .fetch_one(pool)
    .await?;
    if running >= dag.max_active_tasks {
        dependencies.push(Dependency {
            name: "Task Instance Slots Available",
            reason: format!(
                "The maximum number of running tasks ({}) for this task's DAG '{dag_id}' has been reached.",
                dag.max_active_tasks
            ),
        });
    }

    if let Some(pool_row) = pool_row(pool, &info.pool).await? {
        let mut states = vec!["running".to_string(), "queued".to_string()];
        if pool_row.include_deferred {
            states.push("deferred".to_string());
        }
        let occupied: i64 = sqlx::query_scalar(
            "select coalesce(sum(pool_slots), 0)::bigint from task_instance \
             where pool = $1 and state = any($2)",
        )
        .bind(&info.pool)
        .bind(&states)
        .fetch_one(pool)
        .await?;
        let occupied_state = info
            .state
            .as_deref()
            .is_some_and(|state| states.iter().any(|known| known == state));
        let open = if occupied_state {
            pool_row.slots - occupied as i32 + info.pool_slots
        } else {
            pool_row.slots - occupied as i32
        };
        if pool_row.slots != -1 && open < info.pool_slots {
            dependencies.push(Dependency {
                name: "Pool Slots Available",
                reason: format!(
                    "Not scheduling since there are {open} open slots in pool {} and require {} pool slots",
                    info.pool, info.pool_slots
                ),
            });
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
        if let Some(start_date) = dag.task_start_date
            && logical_date < start_date
        {
            dependencies.push(Dependency {
                name: "Logical Date",
                reason: format!(
                    "The logical date is {} but this is before the task's start date {}.",
                    isoformat(logical_date),
                    isoformat(start_date)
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
    map_index: i32,
    region_id: Option<Uuid>,
) -> Result<Option<Collection>, String> {
    let pool = crate::task_state_store::db().await?;
    let info = load(pool, dag_id, run_id, task_id, map_index, region_id)
        .await
        .map_err(|err| err.to_string())?;
    let Some(info) = info else { return Ok(None) };
    if !matches!(info.state.as_deref(), None | Some("scheduled")) {
        return Ok(Some(Collection {
            dependencies: Vec::new(),
        }));
    }
    let version = info
        .dag_version_id
        .as_deref()
        .or(info.created_version_id.as_deref());
    let data = serialized(pool, dag_id, version)
        .await
        .map_err(|err| err.to_string())?
        .ok_or_else(|| "serialized Dag not found".to_string())?;
    let dag = dag_view(&data, task_id)
        .map_err(|()| "unsupported Dag shape".to_string())?
        .ok_or_else(|| "task not found in the serialized Dag".to_string())?;
    compute(pool, &info, &dag, dag_id)
        .await
        .map(Some)
        .map_err(|err| err.to_string())
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn a_given_region_replaces_the_sentinel_default() {
        let region = Uuid::from_u128(7);
        assert_eq!(region_filter(-1, None), Some(Uuid::nil()));
        assert_eq!(region_filter(2, None), None);
        assert_eq!(region_filter(-1, Some(region)), Some(region));
        assert_eq!(region_filter(2, Some(region)), Some(region));
    }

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
    }

    #[test]
    fn task_end_dates_are_declined() {
        let data = json!({
            "dag": {
                "max_active_tasks": 16,
                "tasks": [{"__var": {"task_id": "bash", "end_date": "2026-01-01T00:00:00+00:00"}}],
            }
        });
        assert!(dag_view(&data, "bash").is_err());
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
