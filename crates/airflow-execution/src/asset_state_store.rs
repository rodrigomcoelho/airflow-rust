//! `GET|PUT|DELETE /execution/store/asset/{by-name,by-uri}/...` — the asset state store.
//!
//! Sources: `execution_api/routes/asset_state_store.py:107-270` (routes, asset resolution, error
//! shapes), `state/metastore.py:95-130,332-372` (writer attribution and upsert), and the router
//! prefix `/store/asset` (`execution_api/routes/__init__.py:69`).

use chrono::{DateTime, Utc};
use serde::Deserialize;
use serde_json::{Value, json};
use sqlx::{PgPool, Row};

use crate::port::ExecutionError;

/// `AssetStateStorePutBody`, `extra="forbid"`.
#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PutBody {
    pub value: Value,
    pub expires_at: Option<DateTime<Utc>>,
}

/// `ASSET_WATCHER_ID = UUID(int=0)`.
const WATCHER_ID: &str = "00000000-0000-0000-0000-000000000000";

fn asset_not_found(by: &str, value: &str) -> ExecutionError {
    ExecutionError::NotFound(json!({
        "reason": "not_found",
        "message": format!("Asset with {by}='{value}' not found"),
    }))
}

/// `_resolve_asset_id_by_name` / `_by_uri`: the asset must be declared by a DAG (`asset_active`).
async fn resolve(pool: &PgPool, column: &str, value: &str) -> Result<i64, ExecutionError> {
    let query = format!(
        "select a.id from asset a join asset_active aa on aa.name = a.name and aa.uri = a.uri where a.{column} = $1 limit 1"
    );
    let id: Option<i32> = sqlx::query_scalar(sqlx::AssertSqlSafe(query))
        .bind(value)
        .fetch_optional(pool)
        .await?;
    id.map(i64::from)
        .ok_or_else(|| asset_not_found(column, value))
}

fn key_not_found(key: &str) -> ExecutionError {
    ExecutionError::NotFound(json!({
        "reason": "not_found",
        "message": format!("Asset state store key '{key}' not found"),
    }))
}

pub async fn get(
    pool: &PgPool,
    column: &str,
    value: &str,
    key: &str,
) -> Result<Value, ExecutionError> {
    let asset_id = resolve(pool, column, value).await?;
    let stored: Option<String> =
        sqlx::query_scalar("select value from asset_state_store where asset_id = $1 and key = $2")
            .bind(asset_id)
            .bind(key)
            .fetch_optional(pool)
            .await?;
    let stored = stored.ok_or_else(|| key_not_found(key))?;
    let value: Value = serde_json::from_str(&stored).map_err(|err| {
        ExecutionError::Internal(format!("asset state store value is not JSON: {err}"))
    })?;
    Ok(json!({ "value": value }))
}

/// Writer attribution of the calling task (`_fetch_ti_writer_fields`); the watcher id has none.
struct Writer {
    kind: &'static str,
    dag_id: Option<String>,
    run_id: Option<String>,
    task_id: Option<String>,
    map_index: Option<i32>,
    task_instance_id: Option<uuid::Uuid>,
    region_id: Option<uuid::Uuid>,
    region_index: Option<i32>,
    try_number: Option<i32>,
}

async fn writer(pool: &PgPool, subject: Option<&str>) -> Result<Writer, ExecutionError> {
    let Some(subject) = subject else {
        return Ok(Writer {
            kind: "watcher",
            dag_id: None,
            run_id: None,
            task_id: None,
            map_index: None,
            task_instance_id: None,
            region_id: None,
            region_index: None,
            try_number: None,
        });
    };
    let id = uuid::Uuid::parse_str(subject).map_err(|_| {
        ExecutionError::NotFound(json!({ "reason": "not_found", "message": format!("Task instance {subject} not found") }))
    })?;
    if id.to_string() == WATCHER_ID {
        return Ok(Writer {
            kind: "watcher",
            dag_id: None,
            run_id: None,
            task_id: None,
            map_index: None,
            task_instance_id: None,
            region_id: None,
            region_index: None,
            try_number: None,
        });
    }
    let row = sqlx::query(
        "select dag_id, run_id, task_id, region_index, region_id, try_number from task_instance where id = $1",
    )
    .bind(id)
    .fetch_optional(pool)
    .await?
    .ok_or_else(|| {
        ExecutionError::NotFound(json!({ "reason": "not_found", "message": format!("Task instance {id} not found") }))
    })?;
    let region_index: i32 = row.try_get("region_index")?;
    Ok(Writer {
        kind: "task",
        dag_id: Some(row.try_get("dag_id")?),
        run_id: Some(row.try_get("run_id")?),
        task_id: Some(row.try_get("task_id")?),
        map_index: Some(region_index),
        task_instance_id: Some(id),
        region_id: Some(row.try_get("region_id")?),
        region_index: Some(region_index),
        try_number: Some(row.try_get("try_number")?),
    })
}

pub async fn set(
    pool: &PgPool,
    column: &str,
    value_name: &str,
    key: &str,
    body: &PutBody,
    subject: Option<&str>,
) -> Result<(), ExecutionError> {
    if body.value.is_null() {
        return Err(ExecutionError::Unprocessable(
            "value cannot be null".to_string(),
        ));
    }
    let asset_id = resolve(pool, column, value_name).await?;
    let writer = writer(pool, subject).await?;
    let value = airflow_daghash::python_json(&body.value);
    sqlx::query(
        r#"
        insert into asset_state_store (
            asset_id, key, value, updated_at, last_updated_by_kind, last_updated_by_dag_id,
            last_updated_by_run_id, last_updated_by_task_id, last_updated_by_map_index,
            last_updated_by_task_instance_id, last_updated_by_region_id,
            last_updated_by_region_index, last_updated_by_try_number
        ) values ($1, $2, $3, now(), $4, $5, $6, $7, $8, $9, $10, $11, $12)
        on conflict (asset_id, key) do update
           set value = excluded.value, updated_at = excluded.updated_at,
               last_updated_by_kind = excluded.last_updated_by_kind,
               last_updated_by_dag_id = excluded.last_updated_by_dag_id,
               last_updated_by_run_id = excluded.last_updated_by_run_id,
               last_updated_by_task_id = excluded.last_updated_by_task_id,
               last_updated_by_map_index = excluded.last_updated_by_map_index,
               last_updated_by_task_instance_id = excluded.last_updated_by_task_instance_id,
               last_updated_by_region_id = excluded.last_updated_by_region_id,
               last_updated_by_region_index = excluded.last_updated_by_region_index,
               last_updated_by_try_number = excluded.last_updated_by_try_number
        "#,
    )
    .bind(asset_id)
    .bind(key)
    .bind(value)
    .bind(writer.kind)
    .bind(&writer.dag_id)
    .bind(&writer.run_id)
    .bind(&writer.task_id)
    .bind(writer.map_index)
    .bind(writer.task_instance_id)
    .bind(writer.region_id)
    .bind(writer.region_index)
    .bind(writer.try_number)
    .execute(pool)
    .await?;
    Ok(())
}

pub async fn delete(
    pool: &PgPool,
    column: &str,
    value_name: &str,
    key: &str,
) -> Result<(), ExecutionError> {
    let asset_id = resolve(pool, column, value_name).await?;
    sqlx::query("delete from asset_state_store where asset_id = $1 and key = $2")
        .bind(asset_id)
        .bind(key)
        .execute(pool)
        .await?;
    Ok(())
}

pub async fn clear(pool: &PgPool, column: &str, value_name: &str) -> Result<(), ExecutionError> {
    let asset_id = resolve(pool, column, value_name).await?;
    sqlx::query("delete from asset_state_store where asset_id = $1")
        .bind(asset_id)
        .execute(pool)
        .await?;
    Ok(())
}
