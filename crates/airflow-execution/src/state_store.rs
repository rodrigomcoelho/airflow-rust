//! `GET|PUT|DELETE /execution/task-instances/{ti}/{key}` and `DELETE /task-instances/{ti}` — the
//! task state store.
//!
//! Sources: `execution_api/routes/task_state_store.py:52-110` (routes and error shapes),
//! `execution_api/datamodels/task_state_store.py:23-40` (body/response), and
//! `state/metastore.py:246-320` (the metastore backend's queries; the store keeps the Python
//! `json.dumps` text so a dump matches).

use chrono::{DateTime, Utc};
use serde::Deserialize;
use serde_json::{Value, json};
use sqlx::{PgPool, Row};

use crate::port::ExecutionError;

/// `TaskStateStorePutBody` (`datamodels/task_state_store.py:31-40`), `extra="forbid"`.
#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PutBody {
    pub value: Value,
    pub expires_at: Option<DateTime<Utc>>,
}

#[derive(Debug, Clone)]
struct Scope {
    dag_id: String,
    run_id: String,
    task_id: String,
    region_index: i32,
    region_id: uuid::Uuid,
}

/// `_get_task_scope_for_ti` (`routes/task_state_store.py:53-67`): an archived attempt is the same
/// 404 as an unknown one, and the scope is the attempt's own region.
async fn scope(pool: &PgPool, ti_id: &str) -> Result<Scope, ExecutionError> {
    let not_found = || {
        ExecutionError::NotFound(json!({
            "reason": "not_found",
            "message": format!("Task instance {ti_id} not found"),
        }))
    };
    let id = uuid::Uuid::parse_str(ti_id).map_err(|_| not_found())?;
    // The reference ORM eager-joins `dag_run`, so a missing run is already a missing task instance.
    let row = sqlx::query(
        r#"
        select ti.dag_id, ti.run_id, ti.task_id, ti.region_index, ti.region_id
          from task_instance ti
          join dag_run dr on dr.dag_id = ti.dag_id and dr.run_id = ti.run_id
         where ti.id = $1 and ti.working_set
        "#,
    )
    .bind(id)
    .fetch_optional(pool)
    .await?
    .ok_or_else(not_found)?;
    Ok(Scope {
        dag_id: row.try_get("dag_id")?,
        run_id: row.try_get("run_id")?,
        task_id: row.try_get("task_id")?,
        region_index: row.try_get("region_index")?,
        region_id: row.try_get("region_id")?,
    })
}

/// `DagRunNotFound` in the write path: 404 from API version 2026-10-30 on, an unhandled 500 before.
fn missing_dag_run(scope: &Scope, api_version: &str) -> ExecutionError {
    let message = format!(
        "DagRun with dag_id={} and run_id={} not found",
        scope.dag_id, scope.run_id
    );
    if api_version < "2026-10-30" {
        return ExecutionError::Internal(message);
    }
    ExecutionError::NotFound(json!({ "reason": "not_found", "message": message }))
}

fn key_not_found(key: &str) -> ExecutionError {
    ExecutionError::NotFound(json!({
        "reason": "not_found",
        "message": format!("Task state store key '{key}' not found"),
    }))
}

/// `GET /{ti}/{key}`: the stored JSON, or 404.
pub async fn get(pool: &PgPool, ti_id: &str, key: &str) -> Result<Value, ExecutionError> {
    let scope = scope(pool, ti_id).await?;
    let stored: Option<String> = sqlx::query_scalar(
        r#"
        select value from task_state_store
         where dag_id = $1 and run_id = $2 and task_id = $3
           and region_id = $4 and region_index = $5 and key = $6
        "#,
    )
    .bind(&scope.dag_id)
    .bind(&scope.run_id)
    .bind(&scope.task_id)
    .bind(scope.region_id)
    .bind(scope.region_index)
    .bind(key)
    .fetch_optional(pool)
    .await?;
    let stored = stored.ok_or_else(|| key_not_found(key))?;
    let value: Value = serde_json::from_str(&stored).map_err(|err| {
        ExecutionError::Internal(format!("task state store value is not JSON: {err}"))
    })?;
    Ok(json!({ "value": value }))
}

/// `PUT /{ti}/{key}`: upsert keyed by the attempt's region and the key.
pub async fn set(
    pool: &PgPool,
    ti_id: &str,
    key: &str,
    body: &PutBody,
    api_version: &str,
) -> Result<(), ExecutionError> {
    if body.value.is_null() {
        return Err(ExecutionError::Unprocessable(
            "value cannot be null".to_string(),
        ));
    }
    let scope = scope(pool, ti_id).await?;
    let dag_run_id: Option<i32> =
        sqlx::query_scalar("select id from dag_run where dag_id = $1 and run_id = $2")
            .bind(&scope.dag_id)
            .bind(&scope.run_id)
            .fetch_optional(pool)
            .await?;
    let Some(dag_run_id) = dag_run_id else {
        return Err(missing_dag_run(&scope, api_version));
    };
    let value = airflow_daghash::python_json(&body.value);
    sqlx::query(
        r#"
        insert into task_state_store (
            dag_run_id, dag_id, run_id, task_id, region_id, region_index, key, value,
            updated_at, expires_at
        ) values ($1, $2, $3, $4, $5, $6, $7, $8, now(), $9)
        on conflict (dag_run_id, task_id, region_id, region_index, key) do update
           set value = excluded.value, updated_at = excluded.updated_at,
               expires_at = excluded.expires_at
        "#,
    )
    .bind(dag_run_id)
    .bind(&scope.dag_id)
    .bind(&scope.run_id)
    .bind(&scope.task_id)
    .bind(scope.region_id)
    .bind(scope.region_index)
    .bind(key)
    .bind(value)
    .bind(body.expires_at)
    .execute(pool)
    .await?;
    Ok(())
}

/// `DELETE /{ti}/{key}`: idempotent.
pub async fn delete(pool: &PgPool, ti_id: &str, key: &str) -> Result<(), ExecutionError> {
    let scope = scope(pool, ti_id).await?;
    sqlx::query(
        r#"
        delete from task_state_store
         where dag_id = $1 and run_id = $2 and task_id = $3
           and region_id = $4 and region_index = $5 and key = $6
        "#,
    )
    .bind(&scope.dag_id)
    .bind(&scope.run_id)
    .bind(&scope.task_id)
    .bind(scope.region_id)
    .bind(scope.region_index)
    .bind(key)
    .execute(pool)
    .await?;
    Ok(())
}

/// `DELETE /{ti}`: every key of this attempt (`all_map_indices=False`).
pub async fn clear(pool: &PgPool, ti_id: &str) -> Result<(), ExecutionError> {
    let scope = scope(pool, ti_id).await?;
    sqlx::query(
        r#"
        delete from task_state_store
         where dag_id = $1 and run_id = $2 and task_id = $3
           and region_id = $4 and region_index = $5
        "#,
    )
    .bind(&scope.dag_id)
    .bind(&scope.run_id)
    .bind(&scope.task_id)
    .bind(scope.region_id)
    .bind(scope.region_index)
    .execute(pool)
    .await?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn scope() -> Scope {
        Scope {
            dag_id: "d".to_string(),
            run_id: "r".to_string(),
            task_id: "t".to_string(),
            region_index: -1,
            region_id: uuid::Uuid::nil(),
        }
    }

    #[test]
    fn missing_dag_run_is_version_gated() {
        let error = missing_dag_run(&scope(), "2026-10-30");
        assert_eq!(error.status(), 404);
        assert_eq!(
            error.body(),
            r#"{"detail":{"reason":"not_found","message":"DagRun with dag_id=d and run_id=r not found"}}"#
        );
        assert_eq!(missing_dag_run(&scope(), "2026-12-01").status(), 404);

        let error = missing_dag_run(&scope(), "2026-06-30");
        assert_eq!(error.status(), 500);
        assert_eq!(error.body(), r#"{"detail":"Internal Server Error"}"#);
    }
}
