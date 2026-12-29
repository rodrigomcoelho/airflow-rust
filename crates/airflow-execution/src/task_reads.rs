//! Task-instance writes and asset reads the Task SDK makes through the supervisor: the DagRun
//! note and the XCom delete the runtime writes, plus the inlets/outlets check.
//!
//! Sources: `execution_api/routes/task_instances.py:1188-1240` (dag-run note),
//! `execution_api/routes/xcoms.py:799-825` + `:828-900` (delete and writer resolution),
//! `:1858-1912` (validate inlets and outlets).
//!
//! The count/states/breadcrumbs/previous reads moved to `task_groups`, which resolves task groups
//! and loop/region coordinates.

use std::collections::HashSet;

use chrono::{DateTime, Utc};
use serde_json::{Value, json};
use sqlx::{PgPool, Row};

use crate::port::ExecutionError;

/// Filters shared by `count` and `states` (`task_instances.py:1546-1560`).
#[derive(Default)]
pub struct Filters {
    pub map_index: Option<i32>,
    pub task_ids: Option<Vec<String>>,
    pub task_group_id: Option<String>,
    pub logical_dates: Option<Vec<DateTime<Utc>>>,
    pub run_ids: Option<Vec<String>>,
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
    let row = sqlx::query(
        r#"
        select sd.data, sd.data_compressed from serialized_dag sd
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
    .await?;
    let data = match row {
        Some(row) => airflow_db::serialized_row_data(&row)?,
        None => None,
    };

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
