//! Native reads for the task and task-group pages (RT-20/RT-21).
//!
//! `pages/Task/{Task,Header}.tsx` and `pages/GroupTaskInstance/{GroupTaskInstance,Header}.tsx`
//! read the same collections the Dag shell already reads. This module adds only the Dag-scoped
//! HITL count the task page needs to decide whether its Required Actions tab exists
//! (`useRequiredActionTabs.ts`); the rest of the data comes from `ui::detail` and `ui::grid`.

use crate::error::ApiError;

/// `GET /api/v2/dags/{dag_id}/dagRuns/{dag_run_id}/taskInstances` for the group page's table.
///
/// The route path scopes the run; the query keeps the page's filters and the `task_group_id`
/// expansion.
pub async fn task_instances(dag_id: &str, run_id: &str, query: &str) -> Result<String, ApiError> {
    airflow_dags::task_instances::task_instances_scoped(dag_id, run_id, query)
        .await
        .map(|collection| collection.to_json())
        .map_err(ApiError::from)
}

/// `GET /api/v2/dags/{dag_id}/dagRuns/~/hitlDetails` narrowed to one task or task-group prefix.
///
/// The task page asks with `task_id` (exact) or `task_id_prefix_pattern` (a group), the pair
/// `useRequiredActionTabs.ts` builds from the route. The answer has the same collection shape as
/// the global list, so the caller only reads `total_entries` and the row states.
pub async fn task_hitl(dag_id: &str, query: &str) -> Result<String, ApiError> {
    let params = airflow_dags::hitl::parse_params(query)
        .map_err(|error| ApiError::BadRequest(error.body()))?;
    let pool = airflow_db::pool().await.ok_or_else(db_unavailable)?;
    airflow_dags::hitl::details(pool, dag_id, "~", &params)
        .await
        .map(|collection| collection.to_json())
        .map_err(|error| ApiError::Internal(error.to_string()))
}

fn db_unavailable() -> ApiError {
    ApiError::Internal("database unavailable".to_string())
}
