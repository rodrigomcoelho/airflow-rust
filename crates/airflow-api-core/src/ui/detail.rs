//! Native `/api/v2/dags*` reads and writes the detail shell uses, plus the buffered grid
//! summaries companion.
//!
//! Sources (Apache Airflow 3.4.0):
//! - `airflow-core/src/airflow/ui/src/layouts/Details/DetailsLayout.tsx:90-205` reads the Dag,
//!   the selected run and the pending runs;
//! - `.../DagBreadcrumb.tsx:127-296` reads the Dag details, the run, the task and the task
//!   instance behind the crumbs;
//! - `.../ToggleGroups.tsx`, `.../PanelButtons.tsx` and `components/TriggerDag/*` are the
//!   pause/trigger writes.
//!
//! The detail shell has no owned route yet (FND-09), so these functions are the shared read/write
//! surface the Wave 2 route units call instead of re-porting the endpoints. They defer to
//! `airflow-dags`, which owns the SQL and the REST body validation; this layer only maps errors
//! and opens the pool. Grid reads keep using [`super::grid`].
//!
//! `grid_summaries` is the buffered companion to the raw NDJSON `/ui/api/grid/ti_summaries`
//! route: the shell renders the first grid after hydration and can take one object per run in a
//! single response. The streaming route stays the reference behavior for column-by-column
//! painting; this helper exists so a presentational shell does not need its own stream reader.
//!
//! The three page reads below (`dag_tasks`, `dag_task_instances`, `dag_asset_events`) feed the
//! Dag Overview, Tasks and asset-event panels (RT-05/RT-06/RT-07). They reuse the domain crates
//! instead of porting new SQL: `/api/v2/dags/{dag_id}/tasks`, the wildcard
//! `/dagRuns/~/taskInstances` list the Overview filters, and `/api/v2/assets/events` narrowed by
//! `source_dag_id`.

use std::collections::HashSet;

use airflow_dags::ListError;
use airflow_ui_api::dto::grid::GridTISummaries;
use uuid::Uuid;

use crate::error::ApiError;

/// `GET /api/v2/dags/{dag_id}/details` (`routes/public/dags.py:238-300`).
pub async fn dag_details(dag_id: &str, user_id: Option<&str>) -> Result<Option<String>, ApiError> {
    airflow_dags::dag_details::dag_details(dag_id, user_id)
        .await
        .map_err(ApiError::Internal)
}

/// `GET /api/v2/dags/{dag_id}/dagRuns/{dag_run_id}` (`routes/public/dag_run.py`).
pub async fn dag_run(dag_id: &str, run_id: &str) -> Result<Option<String>, ApiError> {
    Ok(airflow_dags::dag_run(dag_id, run_id)
        .await
        .map_err(ApiError::Internal)?
        .map(|run| run.to_json()))
}

/// `GET /api/v2/dags/{dag_id}/dagRuns` (`routes/public/dag_run.py:540-565`).
///
/// The query string is passed through; [`airflow_dags::parse_run_params`] owns the exact
/// FastAPI contract (ordering allow-list, repeated `state`, range keys).
pub async fn dag_runs(dag_id: &str, query: &str) -> Result<String, ApiError> {
    let params = airflow_dags::parse_run_params_unchecked(query).map_err(list_error)?;
    if dag_id != "~" {
        let exists = airflow_dags::has_serialized_dag(dag_id)
            .await
            .map_err(|error| ApiError::Internal(error.to_string()))?;
        if !exists {
            return Err(ApiError::Response {
                status: 404,
                message: format!("The Dag with ID: `{dag_id}` was not found"),
            });
        }
    }
    airflow_dags::dag_runs(dag_id, &params)
        .await
        .map(|collection| collection.to_json())
        .map_err(write_error)
}

/// `GET /ui/dags` with the reference filters (`routes/ui/dags.py:98`).
///
/// `readable_dags` narrows the rows and the total; `None` is the global `DAGs` read.
pub async fn dags(
    query: &str,
    user_id: Option<&str>,
    readable_dags: Option<&HashSet<String>>,
) -> Result<String, ApiError> {
    let collection = super::dags::list(
        airflow_db::pool().await.ok_or_else(db_unavailable)?,
        query,
        user_id,
        readable_dags,
        None,
    )
    .await?;
    serde_json::to_string(&collection).map_err(|error| ApiError::Internal(error.to_string()))
}

/// `GET /api/v2/dags/{dag_id}/tasks/{task_id}` (`routes/public/tasks.py`).
pub async fn task(dag_id: &str, task_id: &str) -> Result<Option<String>, ApiError> {
    Ok(airflow_dags::dag_task(dag_id, task_id)
        .await
        .map_err(ApiError::Internal)?
        .map(|task| task.to_string()))
}

/// The single task instance behind the breadcrumb, filtered by `task_id` and `map_index`.
///
/// `map_index = -1` is the upstream "unmapped" value; the list route accepts it.
pub async fn task_instance(
    dag_id: &str,
    run_id: &str,
    task_id: &str,
    map_index: i64,
) -> Result<Option<String>, ApiError> {
    let query = form_urlencoded::Serializer::new(String::new())
        .append_pair("limit", "1")
        .append_pair("task_id", task_id)
        .append_pair("map_index", &map_index.to_string())
        .finish();
    let params = airflow_dags::parse_ti_list_params(&query).map_err(list_error)?;
    let collection = airflow_dags::task_instances_for(dag_id, run_id, &params).await?;
    collection
        .task_instances
        .first()
        .map(|instance| {
            serde_json::to_string(instance).map_err(|error| ApiError::Internal(error.to_string()))
        })
        .transpose()
}

/// `PATCH /api/v2/dags/{dag_id}` (`routes/public/dags.py:325-363`).
pub async fn patch_dag(
    dag_id: &str,
    body: &[u8],
    update_mask: Option<Vec<String>>,
) -> Result<String, ApiError> {
    airflow_dags::patch_dag(dag_id, body, update_mask)
        .await
        .map_err(write_error)
}

/// `GET /api/v2/dags/{dag_id}/dagRuns/{dag_run_id}/hitlDetails?task_id=…` for the tab strip.
///
/// The list is the same question `useRequiredActionTabs.ts` asks: does this task instance have a
/// HITL detail, and how many of them still wait for an answer? Only the counts are rendered here;
/// the RT-18 tab owns the answers. `query` narrows the list to one exact coordinate.
pub async fn task_instance_hitl(
    dag_id: &str,
    run_id: &str,
    task_id: &str,
    query: &str,
    readable_dags: Option<&HashSet<String>>,
) -> Result<String, ApiError> {
    // The route's own pairs go last: the last value of a repeated parameter wins.
    let query = form_urlencoded::Serializer::new(query.to_string())
        .append_pair("task_id", task_id)
        .append_pair("limit", "100")
        .finish();
    let params = airflow_dags::hitl::parse_params(&query)
        .map_err(|error| ApiError::BadRequest(error.body()))?;
    airflow_dags::hitl::hitl_details_scoped(dag_id, run_id, &params, readable_dags)
        .await
        .map(|collection| collection.to_json())
        .map_err(ApiError::Internal)
}

/// `POST /api/v2/dags/{dag_id}/dagRuns` from the UI (`dag_run.py:782-880`).
///
/// `TriggeredBy::Ui` is what the REST front door infers from the `Referer` header; a server
/// function has no browser referer, so the caller states it directly. The FAB `DAGs` create
/// permission and the drain edit permission are enforced by the server function.
pub async fn trigger_dag(
    dag_id: &str,
    body: &[u8],
    user_id: Option<&str>,
) -> Result<String, ApiError> {
    airflow_dags::create_dag_run(
        dag_id,
        body,
        airflow_dags::TriggeredBy::Ui,
        airflow_dags::RunKind::Manual,
        user_id,
    )
    .await
    .map_err(write_error)
}

/// Parse the URL's region coordinates next to `map_index` as `TaskScopeDep` does.
#[rustfmt::skip]
fn parse_scope(map_index: i32, region: &str) -> Result<airflow_dags::task_scope::Scope, ApiError> {
    let query = if region.is_empty() { format!("map_index={map_index}") } else { format!("map_index={map_index}&{region}") };
    airflow_dags::task_scope::parse(&query, airflow_dags::task_scope::MapIndex::Query, &[]).map_err(scope_error)
}

#[rustfmt::skip]
fn scope_error(error: airflow_dags::task_scope::Error) -> ApiError {
    let body = error.body();
    let message = serde_json::from_str::<serde_json::Value>(&body).ok().and_then(|v| v.get("detail").cloned())
        .map_or_else(|| body.clone(), |d| d.as_str().map_or_else(|| d.to_string(), String::from));
    ApiError::Response { status: error.status(), message }
}

/// The stored region coordinate a task-instance read resolves to (`resolve_task_scope`).
#[rustfmt::skip]
async fn resolved_scope(dag_id: &str, run_id: &str, task_id: &str, map_index: i32, region: &str) -> Result<(Uuid, i32), ApiError> {
    let scope = parse_scope(map_index, region)?;
    airflow_dags::resolve_scope(dag_id, run_id, task_id, scope).await
        .map(|r| (r.region_id, r.region_index)).map_err(scope_error)
}

/// One task instance, for the RT-13 header and the RT-15 details tab.
///
/// The route behind the reference `getMappedTaskInstance` (`routes/public/task_instances.py:162`):
/// one row of the working set addressed by `task_id` and `map_index`.
pub async fn task_instance_record(
    dag_id: &str,
    run_id: &str,
    task_id: &str,
    map_index: i32,
    region: &str,
) -> Result<Option<String>, ApiError> {
    let (region_id, region_index) =
        resolved_scope(dag_id, run_id, task_id, map_index, region).await?;
    airflow_dags::task_instances::dag_task_instance(
        dag_id,
        run_id,
        task_id,
        Some(region_index),
        Some(region_id),
    )
    .await
    .map(|record| record.map(|instance| instance.to_json()))
    .map_err(ApiError::Internal)
}

/// `GET …/taskInstances/{task_id}/tries` (`routes/public/task_instances.py:433`).
pub async fn task_instance_tries(
    dag_id: &str,
    run_id: &str,
    task_id: &str,
    map_index: i32,
    region: &str,
) -> Result<String, ApiError> {
    let (region_id, region_index) =
        resolved_scope(dag_id, run_id, task_id, map_index, region).await?;
    airflow_dags::task_instance_tries(dag_id, run_id, task_id, region_index, Some(region_id))
        .await
        .map(|collection| collection.to_json())
        .map_err(ApiError::Internal)
}

/// `GET …/taskInstances/{task_id}/tries/{task_try_number}` (`routes/public/task_instances.py:962`).
pub async fn task_instance_try(
    dag_id: &str,
    run_id: &str,
    task_id: &str,
    try_number: i32,
    map_index: i32,
    region: &str,
) -> Result<Option<String>, ApiError> {
    let (region_id, region_index) =
        resolved_scope(dag_id, run_id, task_id, map_index, region).await?;
    airflow_dags::task_instance_try(
        dag_id,
        run_id,
        task_id,
        try_number,
        region_index,
        Some(region_id),
    )
    .await
    .map(|record| record.map(|instance| instance.to_json()))
    .map_err(ApiError::Internal)
}

/// `GET …/taskInstances/{task_id}/logs/{try_number}` (`routes/public/log.py:60`), the RT-14 read.
///
/// The native reader serves the local files and the worker's and triggerer's log servers like
/// 3.4.0, and a missing log answers 200 with the reason in the source group; remote logs are not
/// native (ADR-073).
pub async fn task_instance_logs(
    dag_id: &str,
    run_id: &str,
    task_id: &str,
    try_number: i32,
    map_index: i32,
    region: &str,
) -> Result<String, ApiError> {
    let (region_id, region_index) =
        resolved_scope(dag_id, run_id, task_id, map_index, region).await?;
    let answer = airflow_dags::logs::read(
        dag_id,
        run_id,
        task_id,
        &try_number.to_string(),
        region_index,
        Some(region_id),
        false,
        "",
    )
    .await
    .map_err(|(status, body)| {
        let message = serde_json::from_str::<serde_json::Value>(&body)
            .ok()
            .and_then(|value| value.get("detail").cloned())
            .map(|detail| match detail {
                serde_json::Value::String(message) => message,
                other => other.to_string(),
            })
            .unwrap_or_else(|| body.clone());
        ApiError::Response { status, message }
    })?;
    answer.text().await.map_err(|err| ApiError::Response {
        status: 500,
        message: err.to_string(),
    })
}

/// `GET …/taskInstances/{task_id}/dependencies` (`routes/public/task_instances.py`, the blocking
/// dependencies of a scheduled try).
pub async fn task_instance_dependencies(
    dag_id: &str,
    run_id: &str,
    task_id: &str,
    map_index: i32,
    region: &str,
) -> Result<Option<String>, ApiError> {
    let (region_id, region_index) =
        resolved_scope(dag_id, run_id, task_id, map_index, region).await?;
    airflow_dags::dependencies::read(dag_id, run_id, task_id, region_index, Some(region_id))
        .await
        .map(|collection| {
            collection.map(|collection| {
                serde_json::to_string(&collection)
                    .expect("TaskDependencyCollection always serialises")
            })
        })
        .map_err(ApiError::Internal)
}

/// `GET …/taskInstances/{task_id}/links`: the operator's extra links.
///
/// The links are Python operator code, so this read needs the configured child
/// (`RUST_API_CHILD`); without it the reference yields an empty set and the details tab renders
/// no heading.
pub async fn task_instance_extra_links(
    dag_id: &str,
    run_id: &str,
    task_id: &str,
    try_number: i32,
    map_index: i32,
    region: &str,
) -> Result<Option<String>, ApiError> {
    if !airflow_dags::extra_links::native() {
        return Ok(None);
    }
    let (region_id, region_index) =
        resolved_scope(dag_id, run_id, task_id, map_index, region).await?;
    let query = form_urlencoded::Serializer::new(String::new())
        .append_pair("try_number", &try_number.to_string())
        .append_pair("map_index", &region_index.to_string())
        .append_pair("region_id", &region_id.to_string())
        .append_pair("region_index", &region_index.to_string())
        .finish();
    let params = airflow_dags::parse_extra_links_query(&query).map_err(write_error)?;
    airflow_dags::extra_links(dag_id, run_id, task_id, &params)
        .await
        .map(Some)
        .map_err(write_error)
}

/// `GET /api/v2/dags/{dag_id}/tasks` (`routes/public/tasks.py`).
pub async fn dag_tasks(dag_id: &str) -> Result<String, ApiError> {
    if !airflow_dags::dag_exists::serialized_dag_exists(dag_id).await? {
        return Err(dag_not_found(dag_id));
    }
    airflow_dags::dag_tasks(dag_id)
        .await
        .map(|collection| collection.to_json())
        .map_err(ApiError::Internal)
}

/// The reference's `get_latest_version_of_dag` refusal for a Dag without a serialized version.
pub(crate) fn dag_not_found(dag_id: &str) -> ApiError {
    ApiError::Response {
        status: 404,
        message: format!("The Dag with ID: `{dag_id}` was not found"),
    }
}

/// `GET /api/v2/dags/{dag_id}/dagRuns/~/taskInstances` (`routes/public/task_instances.py`).
///
/// The Overview reads every run's task instances through the wildcard run id (`~`), exactly like
/// the generated `useTaskInstanceServiceGetTaskInstances({ dagRunId: "~" })` call.
pub async fn dag_task_instances(dag_id: &str, query: &str) -> Result<String, ApiError> {
    // The task pages also filter by `task_group_id`, which this reader expands.
    crate::ui::task_pages::task_instances(dag_id, "~", query).await
}

/// `GET /api/v2/assets/events` (`routes/public/assets.py:293`).
///
/// The supported query keys are the reference's; a value the native route does not parse is a
/// 400, never a silently dropped filter (`asset_events_supported`).
///
/// `readable_dags` narrows the rows, the total and the created runs.
pub async fn dag_asset_events(
    query: &str,
    readable_dags: Option<&HashSet<String>>,
) -> Result<String, ApiError> {
    if !airflow_assets::upstream_events::asset_events_supported(query) {
        return Err(ApiError::BadRequest(
            "Unsupported asset event filter".to_string(),
        ));
    }
    let params = airflow_assets::upstream_events::parse(query).map_err(|error| {
        let status = error.status;
        let detail = serde_json::from_str::<serde_json::Value>(&error.body)
            .ok()
            .and_then(|body| body.get("detail").cloned())
            .map_or(error.body, |detail| {
                detail
                    .as_str()
                    .map(str::to_string)
                    .unwrap_or_else(|| detail.to_string())
            });
        ApiError::Response {
            status,
            message: detail,
        }
    })?;
    let pool = airflow_db::pool().await.ok_or_else(db_unavailable)?;
    airflow_assets::upstream_events::asset_events(pool, &params, readable_dags)
        .await
        .map(|collection| collection.to_json())
        .map_err(|error| ApiError::Internal(error.to_string()))
}

/// The buffered `ti_summaries` read: one [`GridTISummaries`] per run id, in request order.
pub async fn grid_summaries(
    dag_id: &str,
    run_ids: &[String],
) -> Result<Vec<GridTISummaries>, ApiError> {
    grid_summaries_filtered(dag_id, run_ids, &super::grid::TiSummaryFilters::default()).await
}

/// The buffered `ti_summaries` read with the Gantt task-instance date bounds.
pub async fn grid_summaries_filtered(
    dag_id: &str,
    run_ids: &[String],
    filters: &super::grid::TiSummaryFilters,
) -> Result<Vec<GridTISummaries>, ApiError> {
    let pool = airflow_db::pool().await.ok_or_else(db_unavailable)?;
    let mut summaries = Vec::with_capacity(run_ids.len());
    for run_id in run_ids {
        if let Some(summary) =
            super::grid::grid_ti_summaries_for_run_filtered(pool, dag_id, run_id, filters).await?
        {
            summaries.push(summary);
        }
    }
    Ok(summaries)
}

fn db_unavailable() -> ApiError {
    ApiError::Internal("database unavailable".to_string())
}

/// Domain writes already carry FastAPI's status and `detail`; keep both instead of flattening a
/// 409/422 into a 500.
fn write_error(error: airflow_dags::ApiError) -> ApiError {
    match error {
        airflow_dags::ApiError::Internal(message) => ApiError::Internal(message),
        other => {
            let status = other.status();
            let body: serde_json::Value = serde_json::from_str(&other.body())
                .unwrap_or_else(|_| serde_json::json!({ "detail": other.body() }));
            let message = match body.get("detail") {
                Some(serde_json::Value::String(message)) => message.clone(),
                Some(detail) => detail.to_string(),
                None => other.body(),
            };
            ApiError::Response { status, message }
        }
    }
}

fn list_error(error: ListError) -> ApiError {
    match error {
        ListError::Invalid {
            field,
            input,
            message,
            kind,
        } => ApiError::Invalid {
            field,
            input,
            message,
            kind,
        },
        ListError::InvalidMany(errors) => crate::error::first_query_error(errors),
        ListError::Message(message) => ApiError::BadRequest(message),
        ListError::TooMany(values) => {
            ApiError::BadRequest(airflow_dags::dag_list::ordering_too_many_detail(&values))
        }
        other => ApiError::BadRequest(other.body()),
    }
}

#[cfg(test)]
#[rustfmt::skip]
mod tests {
    use super::*;
    use uuid::Uuid;

    const REGION: &str = "11111111-1111-4111-8111-111111111111";

    #[test]
    fn a_region_coordinate_is_parsed_before_resolution() {
        let region = Some(Uuid::parse_str(REGION).unwrap());
        let read = |map_index, query: &str| {
            let s = parse_scope(map_index, query).unwrap();
            (s.map_index, s.region_id, s.region_index)
        };
        assert_eq!(read(2, ""), (2, None, None));
        assert_eq!(read(-1, ""), (-1, None, None));
        let pair = format!("region_id={REGION}&region_index=3");
        assert_eq!(read(-1, &pair), (-1, region, Some(3)));
        assert_eq!(read(3, &pair), (3, region, Some(3)));
        assert_eq!(read(2, &format!("region_id={REGION}")), (2, region, None));
        let status = |map_index, query: &str| match parse_scope(map_index, query) {
            Err(ApiError::Response { status, .. }) => status,
            other => panic!("{other:?}"),
        };
        assert_eq!(status(2, &pair), 400);
        assert_eq!(status(2, "region_index=2"), 400);
        assert_eq!(status(2, "region_id=nope"), 422);
    }
}
