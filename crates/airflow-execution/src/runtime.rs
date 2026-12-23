//! The rest of the supervisor's task-time calls: `PATCH .../skip-downstream`,
//! `PATCH .../rendered-map-index`, `GET .../previous-successful-dagrun`,
//! `GET /execution/dag-runs/{dag_id}/{run_id}`, `GET /execution/dag-runs/{dag_id}/{run_id}/state`
//! and `GET /execution/dags/{dag_id}`.
//!
//! Sources: `execution_api/routes/task_instances.py:1070-1168` (`ti_skip_downstream`),
//! `:1389-1430` (`ti_patch_rendered_map_index`), `:1431-1477` (`get_previous_successful_dagrun`),
//! `execution_api/routes/dag_runs.py:67-83,222-246` (`get_dag_run`, `get_dagrun_state`),
//! `execution_api/routes/dags.py:29-60` (`get_dag`),
//! `execution_api/datamodels/taskinstance.py:256-259,376-402,571-577` (payload shapes, `DagRun`),
//! `execution_api/datamodels/dagrun.py:44-47` (`DagRunStateResponse`),
//! `models/task_coordinates.py:433-453,526-537` (`select_legacy_task_ids`, `has_regions`) and
//! `execution_api/security.py:260-302` (an archived attempt is 410, not 404).
//!
//! Scope of `skip-downstream`: the write itself, with the legacy selection for region-less
//! targets and the region/loop-aware `select_skip_target_ids` for targets with live instances in
//! a dynamic region.

use chrono::{DateTime, Utc};
use serde::Deserialize;
use serde_json::{Value, json};
use sqlx::{PgPool, Row};

use crate::port::{ExecutionError, dag_run_json, enum_value, isoformat_utc};

/// `TISkippedDownstreamTasksStatePayload.tasks`, one element of `list[str | tuple[str, int]]`
/// (`datamodels/taskinstance.py:256-259`): a bare task id or a `(task_id, map_index)` pair.
#[derive(Debug, Deserialize)]
#[serde(untagged)]
pub enum TaskCoordinate {
    Task(String),
    Slot(String, i32),
}

/// `TISkippedDownstreamTasksStatePayload` (`datamodels/taskinstance.py:256-259`), `extra="forbid"`.
#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SkipDownstreamPayload {
    pub tasks: Vec<TaskCoordinate>,
}

fn ti_not_found() -> ExecutionError {
    ExecutionError::NotFound(json!({ "reason": "not_found", "message": "Task Instance not found" }))
}

fn archived() -> ExecutionError {
    ExecutionError::Gone(json!({
        "reason": "not_found",
        "message": "Task Instance not found in the working set; its attempt has been archived",
    }))
}

fn dag_run_not_found(dag_id: &str, run_id: &str) -> ExecutionError {
    ExecutionError::NotFound(json!({
        "reason": "not_found",
        "message": format!("Dag run with dag_id '{dag_id}' and run_id '{run_id}' was not found"),
    }))
}

fn parse_ti_id(id: &str) -> Result<uuid::Uuid, ExecutionError> {
    // `{task_instance_id}` is a `UUID`, so the reference answers 422; every other route of this port
    // reports a malformed id as 404 and the token subject is a UUID anyway.
    uuid::Uuid::parse_str(id).map_err(|_| ti_not_found())
}

/// `_require_live_attempt` (`security.py:281-303`): a mutation from an archived attempt is 410, a
/// mutation from an id nobody ever issued is 404. Both carry the not_found reason pair.
async fn live_attempt(pool: &PgPool, ti_id: uuid::Uuid) -> Result<(), ExecutionError> {
    let row = sqlx::query("select working_set from task_instance where id = $1")
        .bind(ti_id)
        .fetch_optional(pool)
        .await?;
    let Some(row) = row else {
        return Err(ti_not_found());
    };
    match row.try_get::<Option<bool>, _>("working_set")? {
        Some(true) => Ok(()),
        _ => Err(archived()),
    }
}

/// `ti_skip_downstream` (`routes/task_instances.py:1082-1168`): mark the named task instances
/// `skipped`, leaving running/successful/failed ones alone. The client computes the downstream set
/// (`task_runner.py:1697-1703`); this route only writes it.
pub async fn skip_downstream(
    pool: &PgPool,
    id: &str,
    payload: &SkipDownstreamPayload,
) -> Result<(), ExecutionError> {
    let ti_id = parse_ti_id(id)?;
    live_attempt(pool, ti_id).await?;
    let row = sqlx::query(
        "select dag_id, run_id, task_id, dag_version_id, region_id, region_index \
         from task_instance where id = $1 and working_set is true",
    )
    .bind(ti_id)
    .fetch_optional(pool)
    .await?;
    let Some(row) = row else {
        return Err(ti_not_found());
    };
    let dag_id: String = row.try_get("dag_id")?;
    let run_id: String = row.try_get("run_id")?;
    if payload.tasks.is_empty() {
        return Ok(());
    }

    let targets: Vec<(String, Option<i32>)> = payload
        .tasks
        .iter()
        .map(|task| match task {
            TaskCoordinate::Task(task_id) => (task_id.clone(), None),
            TaskCoordinate::Slot(task_id, index) => (task_id.clone(), Some(*index)),
        })
        .collect();
    // The caller's own coordinates scope a skip inside a loop
    // (`routes/task_instances.py:1082-1140`).
    let caller = crate::mapped::Coordinates {
        dag_id,
        run_id,
        task_id: row.try_get("task_id")?,
        dag_version_id: row.try_get("dag_version_id")?,
        region_id: row.try_get("region_id")?,
        region_index: row.try_get("region_index")?,
        is_stub: false,
    };
    let mut tx = pool.begin().await?;
    let ids = crate::mapped::skip_target_ids(&mut tx, &caller, &targets).await?;
    crate::mapped::mark_skipped(&mut tx, &ids).await?;
    tx.commit().await?;
    Ok(())
}

/// `get_dag` (`routes/dags.py:29-60`): the row the supervisor needs to locate the bundle file.
pub async fn dag(pool: &PgPool, dag_id: &str) -> Result<Value, ExecutionError> {
    let row = sqlx::query(
        r#"
        select dag_id, is_paused, bundle_name, bundle_version, relative_fileloc, owners, next_dagrun
        from dag where dag_id = $1
        "#,
    )
    .bind(dag_id)
    .fetch_optional(pool)
    .await?;
    let Some(row) = row else {
        return Err(ExecutionError::NotFound(json!({
            "reason": "not_found",
            "message": format!("The Dag with dag_id: `{dag_id}` was not found"),
        })));
    };
    let tags: Vec<String> =
        sqlx::query_scalar("select name from dag_tag where dag_id = $1 order by name")
            .bind(dag_id)
            .fetch_all(pool)
            .await?;
    Ok(json!({
        "dag_id": row.try_get::<String, _>("dag_id")?,
        "is_paused": row.try_get::<bool, _>("is_paused")?,
        "bundle_name": row.try_get::<Option<String>, _>("bundle_name")?,
        "bundle_version": row.try_get::<Option<String>, _>("bundle_version")?,
        "relative_fileloc": row.try_get::<Option<String>, _>("relative_fileloc")?,
        "owners": row.try_get::<Option<String>, _>("owners")?,
        "tags": tags,
        "next_dagrun": isoformat_utc(row.try_get("next_dagrun")?),
    }))
}

/// `ti_patch_rendered_map_index` (`routes/task_instances.py:1389-1430`). The body is a bare JSON
/// string (`client.py:393` sends `json=rendered_map_index`, the route takes `Body() -> str`), and
/// `rendered_map_index` is `String(250)` on the row (`models/taskinstance.py:1175`).
pub async fn rendered_map_index(
    pool: &PgPool,
    id: &str,
    value: &Value,
) -> Result<(), ExecutionError> {
    let Some(index) = value.as_str() else {
        return Err(ExecutionError::Unprocessable(
            "Input should be a valid string".to_string(),
        ));
    };
    if index.is_empty() {
        return Err(ExecutionError::Unprocessable(
            "rendered_map_index cannot be empty".to_string(),
        ));
    }
    let ti_id = parse_ti_id(id)?;
    live_attempt(pool, ti_id).await?;
    let updated = sqlx::query("update task_instance set rendered_map_index = $2 where id = $1")
        .bind(ti_id)
        .bind(index)
        .execute(pool)
        .await?
        .rows_affected();
    if updated == 0 {
        // The handler's own 404 uses the detail as a bare string (`routes/task_instances.py:1428-1432`).
        return Err(ExecutionError::NotFound(json!("Task Instance not found")));
    }
    Ok(())
}

/// `get_previous_successful_dagrun` (`routes/task_instances.py:1440-1477`): the four dates the task
/// context needs, all null when the Dag run or its logical date is missing. `PrevSuccessfulDagRunResponse`
/// (`datamodels/taskinstance.py:571-577`) is not the whole `DagRun`.
pub async fn previous_successful_dagrun(pool: &PgPool, id: &str) -> Result<Value, ExecutionError> {
    let ti_id = parse_ti_id(id)?;
    let previous = sqlx::query(
        r#"
        select dr.dag_id, dr.logical_date
          from task_instance ti
          join dag_run dr on dr.dag_id = ti.dag_id and dr.run_id = ti.run_id
         where ti.id = $1 and ti.working_set is true
        "#,
    )
    .bind(ti_id)
    .fetch_optional(pool)
    .await?;
    let Some(previous) = previous else {
        return Ok(empty_previous());
    };
    let dag_id: String = previous.try_get("dag_id")?;
    let Some(logical_date) = previous.try_get::<Option<DateTime<Utc>>, _>("logical_date")? else {
        return Ok(empty_previous());
    };
    let row = sqlx::query(
        r#"
        select data_interval_start, data_interval_end, start_date, end_date
          from dag_run
         where dag_id = $1 and logical_date < $2 and state = 'success'
         order by logical_date desc
         limit 1
        "#,
    )
    .bind(&dag_id)
    .bind(logical_date)
    .fetch_optional(pool)
    .await?;
    let Some(row) = row else {
        return Ok(empty_previous());
    };
    Ok(json!({
        "data_interval_start": isoformat_utc(row.try_get("data_interval_start")?),
        "data_interval_end": isoformat_utc(row.try_get("data_interval_end")?),
        "start_date": isoformat_utc(row.try_get("start_date")?),
        "end_date": isoformat_utc(row.try_get("end_date")?),
    }))
}

/// `DagRun.consumed_asset_events` (`datamodels/taskinstance.py:350-362`): the reference
/// lazy-loads the association, so this is one extra query, and only for a run that has events.
async fn with_consumed_asset_events(
    pool: &PgPool,
    row: &sqlx::postgres::PgRow,
    body: &mut Value,
) -> Result<(), ExecutionError> {
    if !row.try_get::<bool, _>("has_consumed_asset_events")? {
        return Ok(());
    }
    let mut connection = pool.acquire().await?;
    let events =
        crate::asset_changes::consumed_asset_events(&mut connection, row.try_get("dag_run_id")?)
            .await?;
    if let Some(object) = body.as_object_mut() {
        object.insert("consumed_asset_events".to_string(), events);
    }
    Ok(())
}

fn empty_previous() -> Value {
    json!({
        "data_interval_start": Value::Null,
        "data_interval_end": Value::Null,
        "start_date": Value::Null,
        "end_date": Value::Null,
    })
}

/// `get_dag_run` (`routes/dag_runs.py:67-83`): `DagRun.model_validate` of one row.
pub async fn dag_run(pool: &PgPool, dag_id: &str, run_id: &str) -> Result<Value, ExecutionError> {
    let row = sqlx::query(
        r#"
        select dr.dag_id, dr.run_id, dr.logical_date, dr.data_interval_start, dr.data_interval_end,
               dr.run_after, dr.start_date as dr_start_date, dr.end_date as dr_end_date,
               dr.clear_number, dr.run_type, dr.state as run_state, dr.conf,
               dr.triggering_user_name, dr.partition_key, dr.partition_date,
               dr.id as dag_run_id,
               exists (select 1 from dagrun_asset_event dae where dae.dag_run_id = dr.id)
                 as has_consumed_asset_events,
               (select n.content from dag_run_note n where n.dag_run_id = dr.id) as note,
               (select bt.team_name from dag d
                  left join dag_bundle_team bt on bt.dag_bundle_name = d.bundle_name
                 where d.dag_id = dr.dag_id) as team_name
          from dag_run dr
         where dr.dag_id = $1 and dr.run_id = $2
        "#,
    )
    .bind(dag_id)
    .bind(run_id)
    .fetch_optional(pool)
    .await?;
    let Some(row) = row else {
        return Err(dag_run_not_found(dag_id, run_id));
    };
    let mut body = dag_run_json(&row)?;
    with_consumed_asset_events(pool, &row, &mut body).await?;
    // `safe_extract_from_orm` copies `note` only from the already-loaded relationship
    // (`datamodels/taskinstance.py:440-447`), and this route's plain `select` never loads it: the
    // reference answers null on a run that has a note.
    if let Some(object) = body.as_object_mut() {
        object.insert("note".to_string(), Value::Null);
    }
    Ok(body)
}

/// `get_dr_count` (`routes/dag_runs.py:249-267`): the number of runs matching the filters.
pub async fn dag_runs_count(
    pool: &PgPool,
    dag_id: &str,
    logical_dates: &[DateTime<Utc>],
    run_ids: &[String],
    states: &[String],
) -> Result<i64, ExecutionError> {
    let count: i64 = sqlx::query_scalar(
        r#"
        select count(*) from dag_run
         where dag_id = $1
           and (cardinality($2::timestamptz[]) = 0 or logical_date = any($2))
           and (cardinality($3::text[]) = 0 or run_id = any($3))
           and (cardinality($4::text[]) = 0 or state = any($4))
        "#,
    )
    .bind(dag_id)
    .bind(logical_dates)
    .bind(run_ids)
    .bind(states)
    .fetch_one(pool)
    .await?;
    Ok(count)
}

/// `get_previous_dagrun` (`routes/dag_runs.py:268-287`): the latest run before the logical date.
pub async fn previous_dag_run(
    pool: &PgPool,
    dag_id: &str,
    logical_date: DateTime<Utc>,
    state: Option<&str>,
) -> Result<Option<Value>, ExecutionError> {
    let row = sqlx::query(
        r#"
        select dr.dag_id, dr.run_id, dr.logical_date, dr.data_interval_start, dr.data_interval_end,
               dr.run_after, dr.start_date as dr_start_date, dr.end_date as dr_end_date,
               dr.clear_number, dr.run_type, dr.state as run_state, dr.conf,
               dr.triggering_user_name, dr.partition_key, dr.partition_date,
               dr.id as dag_run_id,
               exists (select 1 from dagrun_asset_event dae where dae.dag_run_id = dr.id)
                 as has_consumed_asset_events,
               (select n.content from dag_run_note n where n.dag_run_id = dr.id) as note,
               (select bt.team_name from dag d
                  left join dag_bundle_team bt on bt.dag_bundle_name = d.bundle_name
                 where d.dag_id = dr.dag_id) as team_name
          from dag_run dr
         where dr.dag_id = $1 and dr.logical_date < $2
           and ($3::text is null or dr.state = $3)
         order by dr.logical_date desc
         limit 1
        "#,
    )
    .bind(dag_id)
    .bind(logical_date)
    .bind(state)
    .fetch_optional(pool)
    .await?;
    match row {
        None => Ok(None),
        Some(row) => {
            let mut body = dag_run_json(&row)?;
            with_consumed_asset_events(pool, &row, &mut body).await?;
            if let Some(object) = body.as_object_mut() {
                object.insert("note".to_string(), Value::Null);
            }
            Ok(Some(body))
        }
    }
}

/// `get_start_date` (`routes/task_reschedules.py:41-45`): the first reschedule's start date, or null.
pub async fn reschedule_start_date(
    pool: &PgPool,
    ti_id: &str,
) -> Result<Option<Value>, ExecutionError> {
    let Ok(id) = uuid::Uuid::parse_str(ti_id) else {
        return Ok(None);
    };
    let start: Option<DateTime<Utc>> =
        sqlx::query_scalar("select min(start_date) from task_reschedule where ti_id = $1")
            .bind(id)
            .fetch_one(pool)
            .await?;
    Ok(start.map(|value| isoformat_utc(Some(value))))
}

/// `get_dagrun_state` (`routes/dag_runs.py:213-246`): `DagRunStateResponse`, one field.
pub async fn dag_run_state(
    pool: &PgPool,
    dag_id: &str,
    run_id: &str,
) -> Result<Value, ExecutionError> {
    let state: Option<Option<String>> =
        sqlx::query_scalar("select state from dag_run where dag_id = $1 and run_id = $2")
            .bind(dag_id)
            .bind(run_id)
            .fetch_optional(pool)
            .await?;
    let Some(state) = state else {
        return Err(dag_run_not_found(dag_id, run_id));
    };
    // `DagRunState` is not optional, so a null column fails the response model (a 500).
    let Some(state) = state else {
        return Err(ExecutionError::Internal(
            "dag run state is null".to_string(),
        ));
    };
    Ok(json!({ "state": enum_value(&state) }))
}

#[cfg(test)]
mod tests {
    use super::{SkipDownstreamPayload, TaskCoordinate};
    use serde_json::json;

    #[test]
    fn task_coordinates_take_ids_and_slots() {
        let payload: SkipDownstreamPayload =
            serde_json::from_value(json!({"tasks": ["consume", ["produce", -1]]})).expect("parse");
        assert_eq!(payload.tasks.len(), 2);
        assert!(matches!(&payload.tasks[0], TaskCoordinate::Task(task) if task == "consume"));
        assert!(matches!(&payload.tasks[1], TaskCoordinate::Slot(task, -1) if task == "produce"));
    }

    #[test]
    fn task_coordinates_reject_other_shapes() {
        for body in [
            json!({"tasks": [["consume"]]}),
            json!({"tasks": [["consume", 0, 1]]}),
            json!({"tasks": [1]}),
            json!({"tasks": ["consume"], "extra": true}),
        ] {
            assert!(
                serde_json::from_value::<SkipDownstreamPayload>(body).is_err(),
                "accepted an invalid payload"
            );
        }
    }
}
