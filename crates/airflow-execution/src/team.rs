//! `get_team_name_dep` (`execution_api/security.py:363-419`): the team of the task or callback
//! instance behind an Execution API token.
//!
//! Team scoping only exists with `[core] multi_team`; without it the reference returns `None` and
//! every lookup keeps its single-team behaviour. The TI is resolved through
//! `TaskInstance -> DagModel -> DagBundleModel -> Team`; a callback through
//! `Callback -> DagBundleModel -> Team`.

use sqlx::{PgPool, Row};

use crate::port::ExecutionError;

/// The team of `subject` (a task-instance or callback UUID), or `None` without multi-team.
pub async fn team_name(pool: &PgPool, subject: &str) -> Result<Option<String>, sqlx::Error> {
    if !airflow_config::multi_team() {
        return Ok(None);
    }
    let Ok(id) = uuid::Uuid::parse_str(subject) else {
        return Ok(None);
    };
    let from_ti: Option<String> = sqlx::query_scalar(
        r#"
        select bt.team_name
          from task_instance ti
          join dag d on d.dag_id = ti.dag_id
          join dag_bundle_team bt on bt.dag_bundle_name = d.bundle_name
         where ti.id = $1
         limit 1
        "#,
    )
    .bind(id)
    .fetch_optional(pool)
    .await?;
    if from_ti.is_some() {
        return Ok(from_ti);
    }
    sqlx::query_scalar(
        r#"
        select bt.team_name
          from callback c
          join dag_bundle_team bt on bt.dag_bundle_name = c.bundle_name
         where c.id = $1
         limit 1
        "#,
    )
    .bind(id)
    .fetch_optional(pool)
    .await
}

/// The teams of the XCom requester and of the target Dag, in one query: the requester through
/// `TaskInstance -> DagModel -> DagBundleModel -> Team` (`_team_name_for_ti_stmt`,
/// `execution_api/security.py:388-402`), the target through `DagModel -> DagBundleModel -> Team`
/// (`_team_name_for_dag_stmt`, `:405-419`).
async fn xcom_teams(
    pool: &PgPool,
    task_instance_id: uuid::Uuid,
    dag_id: &str,
) -> Result<(Option<String>, Option<String>), sqlx::Error> {
    let row = sqlx::query(
        r#"
        select (select bt.team_name
                  from task_instance ti
                  join dag d on d.dag_id = ti.dag_id
                  join dag_bundle_team bt on bt.dag_bundle_name = d.bundle_name
                 where ti.id = $1
                 limit 1) as requester,
               (select bt.team_name
                  from dag d
                  join dag_bundle_team bt on bt.dag_bundle_name = d.bundle_name
                 where d.dag_id = $2
                 limit 1) as target
        "#,
    )
    .bind(task_instance_id)
    .bind(dag_id)
    .fetch_one(pool)
    .await?;
    Ok((row.try_get("requester")?, row.try_get("target")?))
}

/// `has_xcom_access` (`execution_api/routes/xcoms.py:74-139`): in multi-team mode the XComs of a
/// Dag are scoped to its team. Reads may also reach a global (teamless) Dag; writes and deletes
/// may not. Without multi-team nothing is queried.
pub async fn check_xcom_access(
    pool: &PgPool,
    task_instance_id: uuid::Uuid,
    dag_id: &str,
    write: bool,
) -> Result<(), ExecutionError> {
    if !airflow_config::multi_team() {
        return Ok(());
    }
    let (requester, target) = xcom_teams(pool, task_instance_id, dag_id).await?;
    // Same team (including a teamless task and a global Dag) is always allowed.
    if target == requester || (!write && target.is_none()) {
        return Ok(());
    }
    Err(ExecutionError::Forbidden(serde_json::json!({
        "reason": "access_denied",
        "message": "Task does not have access to this XCom in multi-team mode",
    })))
}
