//! `get_team_name_dep` (`execution_api/security.py:363-433`): the team of the task or callback
//! instance behind an Execution API token.
//!
//! Team scoping only exists with `[core] multi_team`; without it the reference returns `None` and
//! every lookup keeps its single-team behaviour. The requester is resolved through
//! `TaskInstance -> DagModel -> DagBundleModel -> Team`, falling back to
//! `Callback -> DagBundleModel -> Team`; a target Dag through `DagModel -> DagBundleModel -> Team`.

use sqlx::{PgPool, Row};

use crate::port::ExecutionError;

/// `_team_name_for_ti_stmt` (`security.py:405-419`): the team of a task instance's Dag bundle.
const TEAM_FOR_TI: &str = "
        select bt.team_name
          from task_instance ti
          join dag d on d.dag_id = ti.dag_id
          join dag_bundle_team bt on bt.dag_bundle_name = d.bundle_name
         where ti.id = $1
         limit 1";

/// `_team_name_for_callback_stmt` (`security.py:408-419`): the team of a callback's bundle.
const TEAM_FOR_CALLBACK: &str = "
        select bt.team_name
          from callback c
          join dag_bundle_team bt on bt.dag_bundle_name = c.bundle_name
         where c.id = $1
         limit 1";

/// `_team_name_for_dag_stmt` (`security.py:422-433`): the team of a Dag's bundle. It only runs
/// next to the two requester lookups, so it takes the second parameter.
const TEAM_FOR_DAG: &str = "
        select bt.team_name
          from dag d
          join dag_bundle_team bt on bt.dag_bundle_name = d.bundle_name
         where d.dag_id = $2
         limit 1";

/// The team of `subject` (a task-instance or callback UUID), or `None` without multi-team.
pub async fn team_name(pool: &PgPool, subject: &str) -> Result<Option<String>, sqlx::Error> {
    if !airflow_config::multi_team() {
        return Ok(None);
    }
    let Ok(id) = uuid::Uuid::parse_str(subject) else {
        return Ok(None);
    };
    let from_ti: Option<String> = sqlx::query_scalar(TEAM_FOR_TI)
        .bind(id)
        .fetch_optional(pool)
        .await?;
    if from_ti.is_some() {
        return Ok(from_ti);
    }
    sqlx::query_scalar(TEAM_FOR_CALLBACK)
        .bind(id)
        .fetch_optional(pool)
        .await
}

/// The teams of the XCom requester and of the target Dag in one query: the requester is the same
/// task-instance-then-callback lookup as `team_name`, the target is `_team_name_for_dag_stmt`.
async fn xcom_teams(
    pool: &PgPool,
    subject: uuid::Uuid,
    dag_id: &str,
) -> Result<(Option<String>, Option<String>), sqlx::Error> {
    let row = sqlx::query(sqlx::AssertSqlSafe(format!(
        "select ({TEAM_FOR_TI}) as ti_team, ({TEAM_FOR_CALLBACK}) as callback_team, \
                ({TEAM_FOR_DAG}) as dag_team"
    )))
    .bind(subject)
    .bind(dag_id)
    .fetch_one(pool)
    .await?;
    let ti_team: Option<String> = row.try_get("ti_team")?;
    let callback_team: Option<String> = row.try_get("callback_team")?;
    let dag_team: Option<String> = row.try_get("dag_team")?;
    Ok((ti_team.or(callback_team), dag_team))
}

/// `has_xcom_access` (`execution_api/routes/xcoms.py:74-139`): in multi-team mode the XComs of a
/// Dag are scoped to its team. Reads may also reach a global (teamless) Dag; writes and deletes
/// may not. Without multi-team nothing is queried.
pub async fn check_xcom_access(
    pool: &PgPool,
    subject: uuid::Uuid,
    dag_id: &str,
    write: bool,
) -> Result<(), ExecutionError> {
    if !airflow_config::multi_team() {
        return Ok(());
    }
    let (requester, target) = xcom_teams(pool, subject, dag_id).await?;
    // Same team (including a teamless task and a global Dag) is always allowed.
    if target == requester || (!write && target.is_none()) {
        return Ok(());
    }
    Err(ExecutionError::Forbidden(serde_json::json!({
        "reason": "access_denied",
        "message": "Task does not have access to this XCom in multi-team mode",
    })))
}
