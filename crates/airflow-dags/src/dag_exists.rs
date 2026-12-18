//! Existence checks the UI and auth routes use before answering about a Dag.

use sqlx::PgPool;

use crate::api_error::ApiError;

async fn exists(table: &str, dag_id: &str) -> Result<bool, ApiError> {
    let pool: &'static PgPool = airflow_db::pool()
        .await
        .ok_or_else(|| ApiError::Internal("database unavailable".to_string()))?;
    sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
        "select exists(select 1 from {table} where dag_id = $1)"
    )))
    .bind(dag_id)
    .fetch_one(pool)
    .await
    .map_err(|err| ApiError::Internal(err.to_string()))
}

/// Whether `dag_id` has a serialized Dag (`DBDagBag.get_latest_version_of_dag`).
pub async fn serialized_dag_exists(dag_id: &str) -> Result<bool, ApiError> {
    exists("serialized_dag", dag_id).await
}
