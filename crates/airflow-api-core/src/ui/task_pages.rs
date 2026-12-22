//! Native reads for the task and task-group pages (RT-20/RT-21).
//!
//! `pages/Task/{Task,Header}.tsx` and `pages/GroupTaskInstance/{GroupTaskInstance,Header}.tsx`
//! read the same collections the Dag shell already reads. This module adds the run-scoped
//! task-instance list with the `task_group_id` expansion and the Dag-scoped HITL count the task
//! page needs to decide whether its Required Actions tab exists (`useRequiredActionTabs.ts`).

use crate::error::ApiError;

/// `GET /api/v2/dags/{dag_id}/dagRuns/{dag_run_id}/taskInstances` for a detail page's table.
///
/// The path scopes the Dag/run exactly like the reference route; the query keeps the page's
/// filters (including its cursor) and `task_group_id` expands to the group's member task ids the
/// way `QueryTaskInstanceTaskGroupFilter.to_orm` does. An unknown group is the reference's 404.
pub async fn task_instances(dag_id: &str, run_id: &str, query: &str) -> Result<String, ApiError> {
    let (query, group_id) = take_group_filter(query);
    let pool = airflow_db::pool().await.ok_or_else(db_unavailable)?;
    let task_ids = match group_id {
        Some(group_id) => {
            let ids = airflow_dags::task_instances::task_group_task_ids(dag_id, &group_id).await?;
            Some(ids.ok_or_else(|| ApiError::Response {
                status: 404,
                message: format!("Task group {group_id} not found"),
            })?)
        }
        None => None,
    };
    crate::ui::runs::list_task_instances(
        pool,
        &query,
        None,
        Some((dag_id, run_id)),
        task_ids.as_deref(),
    )
    .await
    .and_then(|collection| {
        serde_json::to_string(&collection).map_err(|error| ApiError::Internal(error.to_string()))
    })
}

/// Removes the `task_group_id` pair from the query and returns it with the remaining query.
///
/// The generated client does not know the key, so it reaches the list as a plain filter; the list
/// reader takes ids instead.
fn take_group_filter(query: &str) -> (String, Option<String>) {
    let mut group_id = None;
    let mut pairs = Vec::new();
    for (key, value) in form_urlencoded::parse(query.as_bytes()) {
        if key == "task_group_id" {
            if !value.is_empty() {
                group_id = Some(value.into_owned());
            }
        } else {
            pairs.push((key.into_owned(), value.into_owned()));
        }
    }
    let rest = form_urlencoded::Serializer::new(String::new())
        .extend_pairs(pairs)
        .finish();
    (rest, group_id)
}

/// `GET …/taskInstances/{task_id}/listMapped`: the task's expansion rows for the breadcrumb
/// switcher (reference `useTaskInstanceServiceGetMappedTaskInstances`).
pub async fn mapped_instances(
    dag_id: &str,
    run_id: &str,
    task_id: &str,
    query: &str,
) -> Result<String, ApiError> {
    let params = airflow_dags::parse_mapped_list_params(query)
        .map_err(|error| ApiError::BadRequest(error.body()))?;
    let collection =
        airflow_dags::task_instances::mapped_task_instances(dag_id, run_id, task_id, &params)
            .await
            .map_err(ApiError::from)?;
    serde_json::to_string(&collection).map_err(|error| ApiError::Internal(error.to_string()))
}

/// `GET /api/v2/dags/{dag_id}/dagRuns/~/hitlDetails` narrowed to one task or task-group prefix.
///
/// The task page asks with `task_id` (exact) or `task_id_prefix_pattern` (a group), the pair
/// `useRequiredActionTabs.ts` builds from the route. The answer has the same collection shape as
/// the global list, so the caller only reads `total_entries` and the row states.
pub async fn task_hitl(
    dag_id: &str,
    query: &str,
    readable_dags: Option<&std::collections::HashSet<String>>,
) -> Result<String, ApiError> {
    task_hitl_scoped(dag_id, "~", query, readable_dags).await
}

/// `GET /api/v2/dags/{dag_id}/dagRuns/{run_id}/hitlDetails` for a detail table scoped to a run.
pub async fn task_hitl_scoped(
    dag_id: &str,
    run_id: &str,
    query: &str,
    readable_dags: Option<&std::collections::HashSet<String>>,
) -> Result<String, ApiError> {
    let params = airflow_dags::hitl::parse_params(query)
        .map_err(|error| ApiError::BadRequest(error.body()))?;
    let pool = airflow_db::pool().await.ok_or_else(db_unavailable)?;
    airflow_dags::hitl::details(pool, dag_id, run_id, &params, readable_dags)
        .await
        .map(|collection| collection.to_json())
        .map_err(|error| ApiError::Internal(error.to_string()))
}

fn db_unavailable() -> ApiError {
    ApiError::Internal("database unavailable".to_string())
}
