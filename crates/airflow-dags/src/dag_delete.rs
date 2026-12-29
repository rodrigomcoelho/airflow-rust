//! `DELETE /api/v2/dags/{dag_id}` (`api/common/delete_dag.py:44-95`).
//!
//! Deleting the `dag` row alone leaves the runs, task instances, versions and every other extension
//! table behind. The reference loops over the SQLAlchemy models that carry `dag_id` and deletes
//! the matching rows; this port reads the same set from `information_schema` so a table a future
//! migration adds is covered without a code change, and orders the deletes children-first so
//! foreign keys between metadata tables stay valid. `log` is kept as an audit record
//! (`keep_records_in_log=True`), and import errors are matched by file location instead of
//! `dag_id`.
//!
//! A Dag with a running task instance is refused with 409 before anything is deleted.

use std::collections::{HashMap, HashSet};

use sqlx::PgPool;

#[derive(Debug, PartialEq, Eq)]
pub enum DeleteDagError {
    NotFound,
    RunningTaskInstances,
    Database(String),
}

fn database(error: sqlx::Error) -> DeleteDagError {
    DeleteDagError::Database(error.to_string())
}

/// Deletes every metadata row of `dag_id` and counts the rows of its tables.
pub async fn delete_dag(dag_id: &str) -> Result<u64, DeleteDagError> {
    let pool = airflow_db::pool()
        .await
        .ok_or_else(|| DeleteDagError::Database("database unavailable".to_string()))?;
    delete_dag_in(pool, dag_id).await
}

/// Children before parents, so foreign keys between the metadata tables stay valid.
fn dependency_order(tables: Vec<String>, edges: &[(String, String)]) -> Vec<String> {
    let names: HashSet<&str> = tables.iter().map(String::as_str).collect();
    let mut parents: HashMap<&str, Vec<&str>> = HashMap::new();
    for (child, parent) in edges {
        if child != parent && names.contains(child.as_str()) && names.contains(parent.as_str()) {
            parents
                .entry(parent.as_str())
                .or_default()
                .push(child.as_str());
        }
    }
    let mut remaining: Vec<String> = tables;
    let mut ordered = Vec::with_capacity(remaining.len());
    while !remaining.is_empty() {
        let ready = remaining.iter().position(|table| {
            parents.get(table.as_str()).is_none_or(|children| {
                children
                    .iter()
                    .all(|child| !remaining.iter().any(|left| left == child))
            })
        });
        let Some(index) = ready else {
            ordered.extend(remaining);
            break;
        };
        ordered.push(remaining.remove(index));
    }
    ordered
}

async fn delete_dag_in(pool: &PgPool, dag_id: &str) -> Result<u64, DeleteDagError> {
    let location = sqlx::query_as::<_, (String, Option<String>)>(
        "select bundle_name, relative_fileloc from dag where dag_id = $1",
    )
    .bind(dag_id)
    .fetch_optional(pool)
    .await
    .map_err(database)?
    .ok_or(DeleteDagError::NotFound)?;

    let running: bool = sqlx::query_scalar(
        "select exists(select 1 from task_instance where dag_id = $1 and state = 'running')",
    )
    .bind(dag_id)
    .fetch_one(pool)
    .await
    .map_err(database)?;
    if running {
        return Err(DeleteDagError::RunningTaskInstances);
    }

    let tables: Vec<String> = sqlx::query_scalar(
        "select distinct c.table_name::text from information_schema.columns c \
         join information_schema.tables t \
           on t.table_schema = c.table_schema and t.table_name = c.table_name \
          and t.table_type = 'BASE TABLE' \
         where c.table_schema = 'public' and c.column_name = 'dag_id' \
           and c.table_name <> 'log' order by 1",
    )
    .fetch_all(pool)
    .await
    .map_err(database)?;
    let edges: Vec<(String, String)> = sqlx::query_as(
        "select child.relname::text, parent.relname::text \
         from pg_constraint con \
         join pg_class child on child.oid = con.conrelid \
         join pg_class parent on parent.oid = con.confrelid \
         join pg_namespace ns on ns.oid = child.relnamespace \
         where con.contype = 'f' and ns.nspname = 'public'",
    )
    .fetch_all(pool)
    .await
    .map_err(database)?;
    let tables = dependency_order(tables, &edges);

    let mut transaction = pool.begin().await.map_err(database)?;
    let mut count = 0;
    for table in tables {
        let statement = format!(
            "delete from \"{}\" where dag_id = $1",
            table.replace('"', "\"\"")
        );
        count += sqlx::query(sqlx::AssertSqlSafe(statement))
            .bind(dag_id)
            .execute(&mut *transaction)
            .await
            .map_err(database)?
            .rows_affected();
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
        .map_err(database)?;
    }
    transaction.commit().await.map_err(database)?;
    Ok(count)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parents_are_deleted_after_their_children() {
        let tables = vec!["dag".into(), "dag_version".into(), "task_instance".into()];
        let edges = vec![("task_instance".into(), "dag_version".into())];
        let ordered = dependency_order(tables, &edges);
        let position = |name: &str| ordered.iter().position(|left| left == name).unwrap();
        assert!(position("task_instance") < position("dag_version"));
    }
}
