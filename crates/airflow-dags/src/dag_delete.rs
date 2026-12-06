//! `DELETE /api/v2/dags/{dag_id}` (`api/common/delete_dag.py:44-95`).
//!
//! Airflow's metadata tables do not use foreign keys, so deleting the `dag` row alone leaves the
//! runs, task instances, versions and every other extension table behind. The reference loops
//! over the SQLAlchemy models that carry `dag_id` and deletes the matching rows; this port reads
//! the same set from `information_schema` so a table a future migration adds is covered without
//! a code change. `log` is kept as an audit record (`keep_records_in_log=True`), and import
//! errors are matched by file location instead of `dag_id`.
//!
//! A Dag with a running task instance is refused with 409 before anything is deleted.

use sqlx::PgPool;

#[derive(Debug, PartialEq, Eq)]
pub enum DeleteDagError {
    NotFound,
    RunningTaskInstances,
}

/// Deletes every metadata row of `dag_id`.
pub async fn delete_dag(dag_id: &str) -> Result<(), DeleteDagError> {
    let pool = airflow_db::pool().await.ok_or(DeleteDagError::NotFound)?;
    delete_dag_in(pool, dag_id).await
}

async fn delete_dag_in(pool: &PgPool, dag_id: &str) -> Result<(), DeleteDagError> {
    let location = sqlx::query_as::<_, (String, Option<String>)>(
        "select bundle_name, relative_fileloc from dag where dag_id = $1",
    )
    .bind(dag_id)
    .fetch_optional(pool)
    .await
    .map_err(|_| DeleteDagError::NotFound)?
    .ok_or(DeleteDagError::NotFound)?;

    let running: bool = sqlx::query_scalar(
        "select exists(select 1 from task_instance where dag_id = $1 and state = 'running')",
    )
    .bind(dag_id)
    .fetch_one(pool)
    .await
    .map_err(|_| DeleteDagError::NotFound)?;
    if running {
        return Err(DeleteDagError::RunningTaskInstances);
    }

    let tables: Vec<String> = sqlx::query_scalar(
        "select table_name::text from information_schema.columns \
         where table_schema = 'public' and column_name = 'dag_id' \
           and table_name <> 'log' order by table_name",
    )
    .fetch_all(pool)
    .await
    .map_err(|_| DeleteDagError::NotFound)?;

    let mut transaction = pool.begin().await.map_err(|_| DeleteDagError::NotFound)?;
    for table in tables {
        let statement = format!(
            "delete from \"{}\" where dag_id = $1",
            table.replace('"', "\"\"")
        );
        sqlx::query(sqlx::AssertSqlSafe(statement))
            .bind(dag_id)
            .execute(&mut *transaction)
            .await
            .map_err(|_| DeleteDagError::NotFound)?;
    }
    let (bundle_name, relative_fileloc) = location;
    if let Some(relative_fileloc) = relative_fileloc {
        sqlx::query(
            "delete from import_error where bundle_name = $1 \
             and (source_reference = $2 or filename = $2)",
        )
        .bind(&bundle_name)
        .bind(&relative_fileloc)
        .execute(&mut *transaction)
        .await
        .map_err(|_| DeleteDagError::NotFound)?;
    }
    transaction
        .commit()
        .await
        .map_err(|_| DeleteDagError::NotFound)?;
    Ok(())
}
