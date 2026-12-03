//! Rows for `airflow dags list`, read from the metadata database.

/// The rows `airflow dags list` renders, straight from the metadata database.
use crate::port::DagRow;
use sqlx::Row;

pub async fn load_rows() -> Result<Vec<DagRow>, String> {
    let pool = airflow_db::pool()
        .await
        .ok_or_else(|| "database unavailable".to_string())?;
    let rows = sqlx::query(
        "select dag_id, fileloc, owners, is_paused, bundle_name, bundle_version from dag",
    )
    .fetch_all(pool)
    .await
    .map_err(|err| err.to_string())?;
    rows.iter()
        .map(|row| {
            Ok(DagRow {
                dag_id: row
                    .try_get("dag_id")
                    .map_err(|err: sqlx::Error| err.to_string())?,
                fileloc: row
                    .try_get("fileloc")
                    .map_err(|err: sqlx::Error| err.to_string())?,
                owners: row
                    .try_get("owners")
                    .map_err(|err: sqlx::Error| err.to_string())?,
                is_paused: row
                    .try_get("is_paused")
                    .map_err(|err: sqlx::Error| err.to_string())?,
                bundle_name: row
                    .try_get("bundle_name")
                    .map_err(|err: sqlx::Error| err.to_string())?,
                bundle_version: row
                    .try_get("bundle_version")
                    .map_err(|err: sqlx::Error| err.to_string())?,
            })
        })
        .collect()
}
