//! `get_team_name_dep` (`execution_api/security.py:363-419`): the team of the task or callback
//! instance behind an Execution API token.
//!
//! Team scoping only exists with `[core] multi_team`; without it the reference returns `None` and
//! every lookup keeps its single-team behaviour. The TI is resolved through
//! `TaskInstance -> DagModel -> DagBundleModel -> Team`; a callback through
//! `Callback -> DagBundleModel -> Team`.

use sqlx::PgPool;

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
