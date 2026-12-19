//! Task-instance reads the Task SDK makes through the supervisor: count, states, breadcrumbs,
//! previous TI, plus the DagRun note and the XCom delete the runtime writes.
//!
//! Sources: `execution_api/routes/task_instances.py:1188-1240` (dag-run note), `:1532-1600`
//! (count), `:1599-1715` (previous), `:1715-1778` (states), `:1778-1812` (breadcrumbs);
//! `execution_api/routes/xcoms.py:799-825` + `:828-900` (delete and writer resolution);
//! `models/task_coordinates.py:106-116` (public map index).
//!
//! Shortcut: the previous-TI and `task_group_id` paths only cover rows that live outside a dynamic
//! region and a task-group tree; loop/region expansion and real task groups are the open gaps
//! already recorded for mapped/looped tasks.

use std::collections::HashSet;

use chrono::{DateTime, Utc};
use serde_json::{Map, Value, json};
use sqlx::{PgPool, Row};

use crate::port::{ExecutionError, reject_reserved_xcom_key};

/// The public map index (`task_coordinates.py:106-116`): a plain row reports its region index, a
/// regional row is collapsed to -1.
const PUBLIC_INDEX: &str = "case when ti.region_id = '00000000-0000-0000-0000-000000000000' then ti.region_index else -1 end";

/// Filters shared by `count` and `states` (`task_instances.py:1546-1560`).
#[derive(Default)]
pub struct Filters {
    pub map_index: Option<i32>,
    pub task_ids: Option<Vec<String>>,
    pub task_group_id: Option<String>,
    pub logical_dates: Option<Vec<DateTime<Utc>>>,
    pub run_ids: Option<Vec<String>>,
}

fn split_null(states: Option<&[String]>) -> (bool, Option<Vec<String>>) {
    let Some(states) = states else {
        return (false, None);
    };
    let null_state = states.iter().any(|state| state == "null");
    (
        null_state,
        Some(
            states
                .iter()
                .filter(|state| state.as_str() != "null")
                .cloned()
                .collect(),
        ),
    )
}

/// `GET /execution/task-instances/count` (`get_task_instance_count`).
pub async fn count(
    pool: &PgPool,
    dag_id: &str,
    filters: &Filters,
    states: Option<&[String]>,
) -> Result<i64, ExecutionError> {
    let (null_state, states) = split_null(states);
    let count: i64 = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
        r#"
        select count(*)
          from task_instance ti
          join dag_run dr on dr.dag_id = ti.dag_id and dr.run_id = ti.run_id
         where ti.dag_id = $1 and ti.working_set
           and ($2::int is null or {PUBLIC_INDEX} = $2)
           and ($3::text[] is null or ti.task_id = any($3))
           and ($4::timestamptz[] is null or dr.logical_date = any($4))
           and ($5::text[] is null or ti.run_id = any($5))
           and (case when $6::bool
                     then (ti.state is null or ($7::text[] is not null and ti.state = any($7)))
                     else ($7::text[] is null or ti.state = any($7)) end)
           and ($8::text is null or (ti.task_id = $8 and {PUBLIC_INDEX} = -1))
        "#
    )))
    .bind(dag_id)
    .bind(filters.map_index)
    .bind(&filters.task_ids)
    .bind(&filters.logical_dates)
    .bind(&filters.run_ids)
    .bind(null_state)
    .bind(&states)
    .bind(&filters.task_group_id)
    .fetch_one(pool)
    .await?;
    Ok(count)
}

/// `GET /execution/task-instances/states` (`get_task_instance_states`): `{run_id: {task: state}}`.
pub async fn states(
    pool: &PgPool,
    dag_id: &str,
    filters: &Filters,
) -> Result<Value, ExecutionError> {
    let rows = sqlx::query(sqlx::AssertSqlSafe(format!(
        r#"
        select ti.run_id, ti.task_id, ti.state, {PUBLIC_INDEX} as public_index
          from task_instance ti
         where ti.dag_id = $1 and ti.working_set
           and ($2::int is null or {PUBLIC_INDEX} = $2)
           and ($3::text[] is null or ti.task_id = any($3))
           and ($4::text is null or (ti.task_id = $4 and {PUBLIC_INDEX} = -1))
           and ($5::text[] is null
                or exists (select 1 from dag_run dr
                            where dr.dag_id = ti.dag_id and dr.run_id = ti.run_id
                              and dr.logical_date = any($5)))
           and ($6::text[] is null or ti.run_id = any($6))
         order by ti.run_id, ti.task_id, public_index
        "#
    )))
    .bind(dag_id)
    .bind(filters.map_index)
    .bind(&filters.task_ids)
    .bind(&filters.task_group_id)
    .bind(&filters.logical_dates)
    .bind(&filters.run_ids)
    .fetch_all(pool)
    .await?;
    let mut runs: Map<String, Value> = Map::new();
    for row in rows {
        let run_id: String = row.try_get("run_id")?;
        let task_id: String = row.try_get("task_id")?;
        let index: i32 = row.try_get("public_index")?;
        let key = if index < 0 {
            task_id
        } else {
            format!("{task_id}_{index}")
        };
        let state: Option<String> = row.try_get("state")?;
        let entry = runs
            .entry(run_id)
            .or_insert_with(|| Value::Object(Map::new()));
        if let Value::Object(tasks) = entry {
            tasks.insert(key, state.map_or(Value::Null, Value::String));
        }
    }
    Ok(json!({ "task_states": runs }))
}

/// `GET /execution/task-instances/breadcrumbs` (`get_task_instance_breadcrumbs`).
pub async fn breadcrumbs(
    pool: &PgPool,
    dag_id: &str,
    run_id: &str,
) -> Result<Value, ExecutionError> {
    let rows = sqlx::query(sqlx::AssertSqlSafe(format!(
        r#"
        select ti.task_id, {PUBLIC_INDEX} as map_index, ti.state, ti.operator, ti.duration
          from task_instance ti
         where ti.working_set and ti.dag_id = $1 and ti.run_id = $2
           and ti.state = any($3::text[])
         order by ti.task_id, map_index
        "#
    )))
    .bind(dag_id)
    .bind(run_id)
    .bind(["success", "failed", "skipped", "upstream_failed", "removed"])
    .fetch_all(pool)
    .await?;
    let breadcrumbs: Vec<Value> = rows
        .iter()
        .map(|row| {
            Ok(json!({
                "task_id": row.try_get::<String, _>("task_id")?,
                "map_index": row.try_get::<i32, _>("map_index")?,
                "state": row.try_get::<Option<String>, _>("state")?,
                "operator": row.try_get::<Option<String>, _>("operator")?,
                "duration": row.try_get::<Option<f64>, _>("duration")?,
            }))
        })
        .collect::<Result<Vec<Value>, sqlx::Error>>()?;
    Ok(json!({ "breadcrumbs": breadcrumbs }))
}

/// `GET /execution/task-instances/previous/{dag_id}/{task_id}` (`get_previous_task_instance`),
/// without the loop/region resolver.
pub async fn previous(
    pool: &PgPool,
    dag_id: &str,
    task_id: &str,
    logical_date: Option<DateTime<Utc>>,
    map_index: i32,
    state: Option<&str>,
) -> Result<Value, ExecutionError> {
    let row = sqlx::query(sqlx::AssertSqlSafe(format!(
        r#"
        select ti.task_id, ti.dag_id, ti.run_id, dr.logical_date, ti.start_date, ti.end_date,
               ti.state, ti.try_number, {PUBLIC_INDEX} as map_index, ti.duration
          from task_instance ti
          join dag_run dr on dr.dag_id = ti.dag_id and dr.run_id = ti.run_id
         where ti.working_set and ti.dag_id = $1 and ti.task_id = $2
           and {PUBLIC_INDEX} = $3
           and ($4::timestamptz is null or dr.logical_date < $4)
           and ($5::text is null or ti.state = $5)
         order by dr.logical_date desc, ti.region_index desc
         limit 1
        "#
    )))
    .bind(dag_id)
    .bind(task_id)
    .bind(map_index)
    .bind(logical_date)
    .bind(state)
    .fetch_optional(pool)
    .await?;
    let Some(row) = row else {
        return Ok(Value::Null);
    };
    Ok(json!({
        "task_id": row.try_get::<String, _>("task_id")?,
        "dag_id": row.try_get::<String, _>("dag_id")?,
        "run_id": row.try_get::<String, _>("run_id")?,
        "logical_date": crate::port::isoformat_utc(row.try_get("logical_date")?),
        "start_date": crate::port::isoformat_utc(row.try_get("start_date")?),
        "end_date": crate::port::isoformat_utc(row.try_get("end_date")?),
        "state": row.try_get::<Option<String>, _>("state")?,
        "try_number": row.try_get::<i32, _>("try_number")?,
        "map_index": row.try_get::<i32, _>("map_index")?,
        "duration": row.try_get::<Option<f64>, _>("duration")?,
    }))
}

/// `PATCH /execution/task-instances/{id}/dag-run-note` (`update_dag_run_note`): a `null` note is a
/// no-op, an empty note removes the row, anything else replaces it unattributed.
pub async fn set_dag_run_note(
    pool: &PgPool,
    ti_id: &str,
    note: Option<&str>,
) -> Result<(), ExecutionError> {
    let Ok(ti_id) = uuid::Uuid::parse_str(ti_id) else {
        return Err(ExecutionError::NotFound(json!({
            "reason": "not_found",
            "message": "Task Instance not found",
        })));
    };
    let Some(dag_run_id): Option<i32> = sqlx::query_scalar(
        r#"
        select dr.id from dag_run dr
          join task_instance ti on ti.dag_id = dr.dag_id and ti.run_id = dr.run_id
         where ti.id = $1
        "#,
    )
    .bind(ti_id)
    .fetch_optional(pool)
    .await?
    else {
        return Err(ExecutionError::NotFound(json!({
            "reason": "not_found",
            "message": "Task Instance not found",
        })));
    };
    let Some(note) = note else {
        return Ok(());
    };
    if note.chars().count() > 1000 {
        return Err(ExecutionError::Unprocessable(
            "note must be at most 1000 characters".to_string(),
        ));
    }
    if note.is_empty() {
        sqlx::query("delete from dag_run_note where dag_run_id = $1")
            .bind(dag_run_id)
            .execute(pool)
            .await?;
        return Ok(());
    }
    sqlx::query(
        r#"
        insert into dag_run_note (dag_run_id, user_id, content, created_at, updated_at)
        values ($1, null, $2, now(), now())
        on conflict (dag_run_id) do update
           set content = excluded.content, user_id = null, updated_at = now()
        "#,
    )
    .bind(dag_run_id)
    .bind(note)
    .execute(pool)
    .await?;
    Ok(())
}

/// `DELETE /execution/xcoms/...` (`delete_xcom` + `_find_writer_id`): the caller's own attempt is
/// deleted, otherwise the single live producer of the coordinates.
pub async fn delete_xcom(
    pool: &PgPool,
    token_id: &str,
    dag_id: &str,
    run_id: &str,
    task_id: &str,
    key: &str,
    map_index: i32,
) -> Result<Value, ExecutionError> {
    reject_reserved_xcom_key(key)?;
    let caller = sqlx::query(sqlx::AssertSqlSafe(format!(
        r#"
        select id::text as id, {PUBLIC_INDEX} as public_index
          from task_instance ti
         where ti.id = $1::uuid and ti.dag_id = $2 and ti.run_id = $3 and ti.task_id = $4
        "#
    )))
    .bind(token_id)
    .bind(dag_id)
    .bind(run_id)
    .bind(task_id)
    .fetch_optional(pool)
    .await?;
    let caller_matches = caller.as_ref().is_some_and(|row| {
        row.try_get::<i32, _>("public_index")
            .is_ok_and(|index| index == map_index)
    });

    let target = if let Some(row) = caller.filter(|_| caller_matches) {
        Some(row.try_get::<String, _>("id")?)
    } else {
        let ids = sqlx::query(sqlx::AssertSqlSafe(format!(
            r#"
            select ti.id::text as id
              from task_instance ti
             where ti.working_set and ti.dag_id = $1 and ti.run_id = $2 and ti.task_id = $3
               and {PUBLIC_INDEX} = $4
             limit 2
            "#
        )))
        .bind(dag_id)
        .bind(run_id)
        .bind(task_id)
        .bind(map_index)
        .fetch_all(pool)
        .await?;
        match ids.len() {
            0 => None,
            1 => Some(ids[0].try_get("id")?),
            _ => {
                return Err(ExecutionError::Conflict(json!(format!(
                    "More than one live task instance matches {dag_id}.{task_id} in run {run_id}"
                ))));
            }
        }
    };
    if let Some(target) = target {
        sqlx::query("delete from xcom_v2 where task_instance_id = $1::uuid and key = $2")
            .bind(target)
            .bind(key)
            .execute(pool)
            .await?;
    }
    Ok(json!({ "message": format!("XCom with key: {key} successfully deleted.") }))
}

/// `GET /execution/task-instances/{id}/validate-inlets-and-outlets`
/// (`validate_inlets_and_outlets`, `task_instances.py:1858-1912`): the task's full assets that have
/// no active producer. Asset refs and aliases are skipped, as the reference does.
pub async fn inactive_assets(pool: &PgPool, ti_id: &str) -> Result<Value, ExecutionError> {
    let not_found = || {
        ExecutionError::NotFound(json!({
            "reason": "not_found",
            "message": "Task Instance not found",
        }))
    };
    let Ok(ti_id) = uuid::Uuid::parse_str(ti_id) else {
        return Err(not_found());
    };
    let row = sqlx::query(
        r#"
        select ti.task_id, ti.dag_id, dr.created_dag_version_id::text as version_id
          from task_instance ti
          join dag_run dr on dr.dag_id = ti.dag_id and dr.run_id = ti.run_id
         where ti.id = $1
        "#,
    )
    .bind(ti_id)
    .fetch_optional(pool)
    .await?
    .ok_or_else(not_found)?;
    let task_id: String = row.try_get("task_id")?;
    let dag_id: String = row.try_get("dag_id")?;
    let version_id: Option<String> = row.try_get("version_id")?;
    // `DBDagBag._version_from_dag_run`: the run's version, or the latest when it has none.
    let data: Option<Value> = sqlx::query_scalar(
        r#"
        select sd.data from serialized_dag sd
         where sd.dag_version_id = coalesce(
                 $1::uuid,
                 (select dv.id from dag_version dv
                   where dv.dag_id = $2
                   order by dv.version_number desc
                   limit 1))
        "#,
    )
    .bind(&version_id)
    .bind(&dag_id)
    .fetch_optional(pool)
    .await?
    .flatten();

    let mut keys: Vec<(String, String)> = Vec::new();
    if let Some(data) = data
        && let Some(tasks) = data.pointer("/dag/tasks").and_then(Value::as_array)
    {
        for task in tasks {
            let var = task.get("__var").unwrap_or(task);
            if var.get("task_id").and_then(Value::as_str) != Some(task_id.as_str()) {
                continue;
            }
            for kind in ["inlets", "outlets"] {
                for asset in var
                    .get(kind)
                    .and_then(Value::as_array)
                    .into_iter()
                    .flatten()
                {
                    if asset.get("__type").and_then(Value::as_str) != Some("asset") {
                        continue;
                    }
                    let body = asset.get("__var").unwrap_or(asset);
                    let (Some(name), Some(uri)) = (
                        body.get("name").and_then(Value::as_str),
                        body.get("uri").and_then(Value::as_str),
                    ) else {
                        continue;
                    };
                    let key = (name.to_string(), uri.to_string());
                    if !keys.contains(&key) {
                        keys.push(key);
                    }
                }
            }
        }
    }
    if keys.is_empty() {
        return Ok(json!({ "inactive_assets": [] }));
    }
    let names: Vec<String> = keys.iter().map(|key| key.0.clone()).collect();
    let uris: Vec<String> = keys.iter().map(|key| key.1.clone()).collect();
    let rows = sqlx::query(
        r#"
        select name, uri from asset_active
         where (name, uri) in (select * from unnest($1::text[], $2::text[]))
        "#,
    )
    .bind(&names)
    .bind(&uris)
    .fetch_all(pool)
    .await?;
    let active: HashSet<(String, String)> = rows
        .iter()
        .map(|row| {
            Ok((
                row.try_get::<String, _>("name")?,
                row.try_get::<String, _>("uri")?,
            ))
        })
        .collect::<Result<HashSet<_>, sqlx::Error>>()?;
    let inactive: Vec<Value> = keys
        .iter()
        .filter(|key| !active.contains(*key))
        .map(|(name, uri)| json!({ "name": name, "uri": uri, "type": "Asset" }))
        .collect();
    Ok(json!({ "inactive_assets": inactive }))
}
