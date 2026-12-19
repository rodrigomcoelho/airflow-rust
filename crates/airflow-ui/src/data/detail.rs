//! `/ui/api/detail/*`: the reads and writes of the 3.4.0 detail shell.
//!
//! One module owns the Dag, run, task, task-instance and grid-summary reads the shell and its
//! breadcrumb need, plus the two mutations (pause/drain and trigger). Every read calls
//! `airflow-api-core` in process (ADR-118); every write runs the same-origin check and the FAB
//! `DAGs` permission the REST route enforces. The shell has no owned route yet, so Wave 2 route
//! units mount `DetailsLayout` and inherit this surface instead of porting it again.
//!
//! The wire structs are deliberately the subset the shell consumes. The full records stay in
//! `airflow-dags`; adding a field here is cheaper than depending on the complete REST DTO for
//! every detail route.

use dioxus::prelude::*;
use serde::{Deserialize, Serialize};
use serde_json::Value;

use airflow_ui_api::dto::dags::UiDagCollection;
use airflow_ui_api::dto::grid::GridTISummaries;

use crate::data::key::QueryKey;

/// Generated operation names, used for cache identity and invalidation.
pub const DAG: &str = "DagServiceGetDag";
pub const DAG_DETAILS: &str = "DagServiceGetDagDetails";
pub const DAG_LIST: &str = "DagServiceGetDagsUi";
pub const DAG_RUN: &str = "DagRunServiceGetDagRun";
pub const DAG_RUN_LIST: &str = "DagRunServiceGetDagRuns";
pub const TASK: &str = "TaskServiceGetTask";
pub const TASK_INSTANCE: &str = "TaskInstanceServiceGetTaskInstance";
pub const GRID_RUNS: &str = "GridServiceGetGridRuns";
pub const GRID_STRUCTURE: &str = "GridServiceGetGridStructure";
pub const MAPPED_INSTANCES: &str = "TaskInstanceServiceGetMappedTaskInstances";

/// `DAGResponse` fields the shell renders (`components/TriggerDag/*`, `TogglePause.tsx`).
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct DagDetails {
    pub dag_id: String,
    pub dag_display_name: String,
    pub is_paused: bool,
    #[serde(default = "active_state")]
    pub scheduling_state: String,
    pub is_stale: bool,
    #[serde(default)]
    pub timetable_summary: Option<String>,
    #[serde(default)]
    pub timetable_partitioned: bool,
    #[serde(default)]
    pub allowed_run_types: Option<Vec<String>>,
    #[serde(default)]
    pub is_backfillable: bool,
    #[serde(default)]
    pub start_date: Option<String>,
    #[serde(default)]
    pub end_date: Option<String>,
    /// `DAGDetailsResponse.params`: `{name: {value, schema, description, source}}`.
    #[serde(default)]
    pub params: Value,
    /// Every other field the API returned (tags, owners, doc_md, …). `applies_to` scoping runs on
    /// the API's own JSON, so dropping them would hide scoped plugin tabs.
    #[serde(flatten)]
    pub extra: serde_json::Map<String, Value>,
}

impl DagDetails {
    /// The initial `conf` the trigger form sends: each declared Param's default value.
    pub fn default_conf(&self) -> serde_json::Map<String, Value> {
        let mut conf = serde_json::Map::new();
        let Some(params) = self.params.as_object() else {
            return conf;
        };
        for (name, param) in params {
            if let Some(value) = param.get("value")
                && !value.is_null()
            {
                conf.insert(name.clone(), value.clone());
            }
        }
        conf
    }

    /// `hasDagRunConfig`: an empty config does not offer "trigger with the same config".
    pub fn has_conf(&self) -> bool {
        !self.default_conf().is_empty()
    }
}

/// `DAGRunResponse` fields the shell and its breadcrumb render.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct DagRunSummary {
    pub dag_run_id: String,
    pub dag_id: String,
    #[serde(default)]
    pub logical_date: Option<String>,
    #[serde(default)]
    pub run_after: Option<String>,
    #[serde(default)]
    pub state: Option<String>,
    #[serde(default)]
    pub conf: Option<Value>,
    #[serde(default)]
    pub note: Option<String>,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct DagRunSummaryCollection {
    pub dag_runs: Vec<DagRunSummary>,
    pub total_entries: i64,
}

/// `TaskResponse` fields the breadcrumb and the mapped Details tab render.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct TaskSummary {
    pub task_id: String,
    #[serde(default)]
    pub task_display_name: Option<String>,
    #[serde(default)]
    pub is_mapped: bool,
    #[serde(default)]
    pub operator_name: Option<String>,
    #[serde(default)]
    pub trigger_rule: Option<String>,
    #[serde(default)]
    pub doc_md: Option<String>,
    #[serde(default)]
    pub owner: Option<String>,
    #[serde(default)]
    pub retries: Option<f64>,
    #[serde(default)]
    pub pool: Option<String>,
    #[serde(default)]
    pub pool_slots: Option<f64>,
    #[serde(default)]
    pub queue: Option<String>,
    #[serde(default)]
    pub priority_weight: Option<f64>,
    #[serde(default)]
    pub depends_on_past: bool,
    #[serde(default)]
    pub wait_for_downstream: bool,
}

/// `TaskInstanceResponse` fields the breadcrumb renders.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct TaskInstanceSummary {
    pub task_id: String,
    pub map_index: i64,
    #[serde(default)]
    pub rendered_map_index: Option<String>,
    #[serde(default)]
    pub state: Option<String>,
}

/// The trigger form's payload (`DagRunTriggerParams` after parsing).
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TriggerRequest {
    #[serde(default)]
    pub dag_run_id: Option<String>,
    #[serde(default)]
    pub logical_date: Option<String>,
    #[serde(default)]
    pub data_interval_start: Option<String>,
    #[serde(default)]
    pub data_interval_end: Option<String>,
    #[serde(default)]
    pub conf: Value,
    #[serde(default)]
    pub note: Option<String>,
    #[serde(default)]
    pub partition_key: Option<String>,
    #[serde(default)]
    pub drain_dag: bool,
}

fn active_state() -> String {
    "active".to_string()
}

pub fn dag_details_key(dag_id: &str) -> QueryKey {
    QueryKey::new(DAG_DETAILS).param("dag_id", dag_id)
}

pub fn dag_list_key(query: &str) -> QueryKey {
    QueryKey::new(DAG_LIST).param("query", query)
}

pub fn dag_run_key(dag_id: &str, run_id: &str) -> QueryKey {
    QueryKey::new(DAG_RUN)
        .param("dag_id", dag_id)
        .param("dag_run_id", run_id)
}

pub fn dag_run_list_key(dag_id: &str, query: &str) -> QueryKey {
    QueryKey::new(DAG_RUN_LIST)
        .param("dag_id", dag_id)
        .param("query", query)
}

pub fn task_key(dag_id: &str, task_id: &str) -> QueryKey {
    QueryKey::new(TASK)
        .param("dag_id", dag_id)
        .param("task_id", task_id)
}

pub fn task_instance_key(
    dag_id: &str,
    run_id: &str,
    task_id: &str,
    map_index: i64,
    region: &str,
) -> QueryKey {
    QueryKey::new(TASK_INSTANCE)
        .param("dag_id", dag_id)
        .param("dag_run_id", run_id)
        .param("task_id", task_id)
        .param("map_index", map_index)
        .param("region", region)
}

/// The Dag header's latest-run list query (`Dag.tsx`'s `useDagServiceGetLatestRunInfo`), reused
/// by the grid pager so it shares the cache instead of issuing another `grid/runs` read.
pub const LATEST_RUN_QUERY: &str = "limit=1&order_by=-run_after";

pub fn latest_run_key(dag_id: &str) -> QueryKey {
    dag_run_list_key(dag_id, LATEST_RUN_QUERY)
}

pub fn grid_summaries_key(dag_id: &str, run_ids: &str) -> QueryKey {
    grid_summaries_query_key(dag_id, run_ids, "")
}

/// Like [`grid_summaries_key`], with the encoded Gantt date filters included when present.
pub fn grid_summaries_query_key(dag_id: &str, run_ids: &str, dates: &str) -> QueryKey {
    QueryKey::new("GridServiceGetGridTISummaries")
        .param("dag_id", dag_id)
        .param("run_ids", run_ids)
        .param_opt("dates", (!dates.is_empty()).then_some(dates))
}

pub fn grid_runs_key(query: &str) -> QueryKey {
    QueryKey::new(GRID_RUNS).param("query", query)
}

pub fn grid_structure_key(query: &str) -> QueryKey {
    QueryKey::new(GRID_STRUCTURE).param("query", query)
}

/// `GET /api/v2/dags/{dag_id}/details`.
#[get("/ui/api/detail/dag/{dag_id}")]
pub async fn dag_details(dag_id: String) -> Result<DagDetails, ServerFnError> {
    #[cfg(feature = "server")]
    {
        use crate::data::{auth, server_fns};

        auth::require_one_dag("GET", &dag_id, &[]).await?;

        let claims = auth::claims().await?;
        let body = airflow_api_core::ui::detail::dag_details(&dag_id, claims.sub.as_deref())
            .await
            .map_err(server_fns::api_error)?
            .ok_or_else(|| {
                auth::server_error(404, format!("Dag with id: {dag_id} was not found"))
            })?;
        serde_json::from_str(&body).map_err(|_| auth::server_error(500, "Internal Server Error"))
    }
    #[cfg(not(feature = "server"))]
    {
        unreachable!("the Dioxus macro replaces the body in the client build")
    }
}

/// `GET /ui/dags` for the Dag switcher.
#[get("/ui/api/detail/dags?query")]
pub async fn dags(query: Option<String>) -> Result<UiDagCollection, ServerFnError> {
    #[cfg(feature = "server")]
    {
        use crate::data::{auth, server_fns};

        let readable = auth::require_dag_access(
            "GET",
            None,
            &[
                airflow_fab::authorize::Entity::None,
                airflow_fab::authorize::Entity::Run,
                airflow_fab::authorize::Entity::HitlDetail,
                airflow_fab::authorize::Entity::TaskInstance,
            ],
        )
        .await?
        .readable_dags();
        let claims = auth::claims().await?;
        let body = airflow_api_core::ui::detail::dags(
            query.as_deref().unwrap_or_default(),
            claims.sub.as_deref(),
            readable.as_ref(),
        )
        .await
        .map_err(server_fns::api_error)?;
        serde_json::from_str(&body).map_err(|_| auth::server_error(500, "Internal Server Error"))
    }
    #[cfg(not(feature = "server"))]
    {
        unreachable!("the Dioxus macro replaces the body in the client build")
    }
}

/// `GET /api/v2/dags/{dag_id}/dagRuns`.
#[get("/ui/api/detail/dag/{dag_id}/runs?query")]
pub async fn dag_runs(
    dag_id: String,
    query: Option<String>,
) -> Result<DagRunSummaryCollection, ServerFnError> {
    #[cfg(feature = "server")]
    {
        use crate::data::{auth, server_fns};

        auth::require_one_dag("GET", &dag_id, &[auth::Entity::Run]).await?;
        let body =
            airflow_api_core::ui::detail::dag_runs(&dag_id, query.as_deref().unwrap_or_default())
                .await
                .map_err(server_fns::api_error)?;
        serde_json::from_str(&body).map_err(|_| auth::server_error(500, "Internal Server Error"))
    }
    #[cfg(not(feature = "server"))]
    {
        unreachable!("the Dioxus macro replaces the body in the client build")
    }
}

/// `GET /api/v2/dags/{dag_id}/dagRuns/{dag_run_id}`.
#[get("/ui/api/detail/dag/{dag_id}/run/{run_id}")]
pub async fn dag_run(dag_id: String, run_id: String) -> Result<DagRunSummary, ServerFnError> {
    #[cfg(feature = "server")]
    {
        use crate::data::{auth, server_fns};

        auth::require_one_dag("GET", &dag_id, &[auth::Entity::Run]).await?;
        let body = airflow_api_core::ui::detail::dag_run(&dag_id, &run_id)
            .await
            .map_err(server_fns::api_error)?
            .ok_or_else(|| {
                auth::server_error(
                    404,
                    format!(
                        "The DagRun with dag_id: `{dag_id}` and run_id: `{run_id}` was not found"
                    ),
                )
            })?;
        serde_json::from_str(&body).map_err(|_| auth::server_error(500, "Internal Server Error"))
    }
    #[cfg(not(feature = "server"))]
    {
        unreachable!("the Dioxus macro replaces the body in the client build")
    }
}

/// `GET /api/v2/dags/{dag_id}/tasks/{task_id}`.
#[get("/ui/api/detail/dag/{dag_id}/task/{task_id}")]
pub async fn task(dag_id: String, task_id: String) -> Result<TaskSummary, ServerFnError> {
    #[cfg(feature = "server")]
    {
        use crate::data::{auth, server_fns};

        auth::require_one_dag("GET", &dag_id, &[auth::Entity::Task]).await?;
        let body = airflow_api_core::ui::detail::task(&dag_id, &task_id)
            .await
            .map_err(server_fns::api_error)?
            .ok_or_else(|| {
                auth::server_error(
                    404,
                    format!(
                        "The Task with dag_id: `{dag_id}` and task_id: `{task_id}` was not found"
                    ),
                )
            })?;
        serde_json::from_str(&body).map_err(|_| auth::server_error(500, "Internal Server Error"))
    }
    #[cfg(not(feature = "server"))]
    {
        unreachable!("the Dioxus macro replaces the body in the client build")
    }
}

pub fn mapped_instances_key(dag_id: &str, run_id: &str, task_id: &str, query: &str) -> QueryKey {
    QueryKey::new(MAPPED_INSTANCES)
        .param("dag_id", dag_id)
        .param("dag_run_id", run_id)
        .param("task_id", task_id)
        .param("query", query)
}

/// `GET …/taskInstances/{task_id}/listMapped` for the breadcrumb's map-index options.
#[get("/ui/api/detail/dag/{dag_id}/run/{run_id}/task/{task_id}/mapped?query")]
pub async fn mapped_instances(
    dag_id: String,
    run_id: String,
    task_id: String,
    query: String,
) -> Result<airflow_ui_api::dto::runs::TaskInstanceCollection, ServerFnError> {
    #[cfg(feature = "server")]
    {
        use crate::data::{auth, server_fns};

        auth::require_one_dag("GET", &dag_id, &[auth::Entity::TaskInstance]).await?;
        let body =
            airflow_api_core::ui::task_pages::mapped_instances(&dag_id, &run_id, &task_id, &query)
                .await
                .map_err(server_fns::api_error)?;
        serde_json::from_str(&body).map_err(|_| auth::server_error(500, "Internal Server Error"))
    }
    #[cfg(not(feature = "server"))]
    {
        unreachable!("the Dioxus macro replaces the body in the client build")
    }
}

/// One task instance for the breadcrumb state badge, addressed by the URL's region coordinates.
#[get("/ui/api/detail/dag/{dag_id}/run/{run_id}/task/{task_id}/instance?map_index&region")]
pub async fn task_instance(
    dag_id: String,
    run_id: String,
    task_id: String,
    map_index: i64,
    region: String,
) -> Result<TaskInstanceSummary, ServerFnError> {
    #[cfg(feature = "server")]
    {
        use crate::data::{auth, server_fns};

        auth::require_one_dag("GET", &dag_id, &[auth::Entity::TaskInstance]).await?;
        let body = airflow_api_core::ui::detail::task_instance_record(
            &dag_id,
            &run_id,
            &task_id,
            map_index as i32,
            &region,
        )
        .await
        .map_err(server_fns::api_error)?
        .ok_or_else(|| {
            auth::server_error(
                404,
                format!(
                    "The Task Instance with dag_id: `{dag_id}`, run_id: `{run_id}`, task_id: `{task_id}` and map_index: `{map_index}` was not found"
                ),
            )
        })?;
        serde_json::from_str(&body).map_err(|_| auth::server_error(500, "Internal Server Error"))
    }
    #[cfg(not(feature = "server"))]
    {
        unreachable!("the Dioxus macro replaces the body in the client build")
    }
}

/// `PATCH /api/v2/dags/{dag_id}`: pause, unpause or drain.
#[patch("/ui/api/detail/dag/{dag_id}")]
pub async fn patch_dag(dag_id: String, body: Value) -> Result<DagDetails, ServerFnError> {
    #[cfg(feature = "server")]
    {
        use crate::data::{auth, server_fns};

        auth::require_same_origin()?;
        auth::require_dag_access("PUT", Some(&dag_id), &[]).await?;
        let bytes = serde_json::to_vec(&body)
            .map_err(|_| auth::server_error(400, "Invalid request body"))?;
        let response = airflow_api_core::ui::detail::patch_dag(&dag_id, &bytes, None)
            .await
            .map_err(server_fns::api_error)?;
        serde_json::from_str(&response)
            .map_err(|_| auth::server_error(500, "Internal Server Error"))
    }
    #[cfg(not(feature = "server"))]
    {
        unreachable!("the Dioxus macro replaces the body in the client build")
    }
}

/// `POST /api/v2/dags/{dag_id}/dagRuns`.
#[post("/ui/api/detail/dag/{dag_id}/runs")]
pub async fn trigger_dag(dag_id: String, body: Value) -> Result<DagRunSummary, ServerFnError> {
    #[cfg(feature = "server")]
    {
        use crate::data::{auth, server_fns};

        auth::require_same_origin()?;
        // Creating a run needs the Dag edit grant too, so `drain_dag` asks for nothing more.
        auth::require_dag_access(
            "POST",
            Some(&dag_id),
            &[airflow_fab::authorize::Entity::Run],
        )
        .await?;
        let claims = auth::claims().await?;
        let bytes = serde_json::to_vec(&body)
            .map_err(|_| auth::server_error(400, "Invalid request body"))?;
        let response =
            airflow_api_core::ui::detail::trigger_dag(&dag_id, &bytes, claims.sub.as_deref())
                .await
                .map_err(server_fns::api_error)?;
        serde_json::from_str(&response)
            .map_err(|_| auth::server_error(500, "Internal Server Error"))
    }
    #[cfg(not(feature = "server"))]
    {
        unreachable!("the Dioxus macro replaces the body in the client build")
    }
}

/// The buffered `ti_summaries` read the shell mounts the grid with.
///
/// `dates` is the encoded `start_date_*`/`end_date_*` query fragment the Gantt view applies to
/// task instances; other views omit it and keep the shared un-filtered key.
#[get("/ui/api/detail/grid_summaries/{dag_id}?run_ids&dates")]
pub async fn grid_summaries(
    dag_id: String,
    run_ids: String,
    dates: Option<String>,
) -> Result<Vec<GridTISummaries>, ServerFnError> {
    #[cfg(feature = "server")]
    {
        use crate::data::{auth, server_fns};

        auth::require_dag_or_wildcard(
            "GET",
            &dag_id,
            &[auth::Entity::TaskInstance, auth::Entity::Run],
        )
        .await?;
        let run_ids: Vec<String> = run_ids
            .split('\n')
            .filter(|run_id| !run_id.is_empty())
            .map(str::to_string)
            .collect();
        let filters = match dates.as_deref().filter(|value| !value.is_empty()) {
            Some(dates) => {
                let pairs = form_urlencoded::parse(dates.as_bytes())
                    .map(|(key, value)| (key.into_owned(), value.into_owned()));
                airflow_api_core::ui::grid::TiSummaryFilters::parse_pairs(pairs)
            }
            None => Ok(Default::default()),
        }
        .map_err(server_fns::api_error)?;
        airflow_api_core::ui::detail::grid_summaries_filtered(&dag_id, &run_ids, &filters)
            .await
            .map_err(server_fns::api_error)
    }
    #[cfg(not(feature = "server"))]
    {
        unreachable!("the Dioxus macro replaces the body in the client build")
    }
}

#[cfg(all(test, feature = "server"))]
mod tests {
    use dioxus::server::ServerFunction;

    #[test]
    fn every_detail_read_and_write_is_registered() {
        let paths: Vec<&str> = ServerFunction::collect()
            .iter()
            .map(|function| function.path())
            .collect();
        for path in [
            "/ui/api/detail/dag/{dag_id}",
            "/ui/api/detail/dags",
            "/ui/api/detail/dag/{dag_id}/runs",
            "/ui/api/detail/dag/{dag_id}/run/{run_id}",
            "/ui/api/detail/dag/{dag_id}/task/{task_id}",
            "/ui/api/detail/dag/{dag_id}/run/{run_id}/task/{task_id}/instance",
            "/ui/api/detail/grid_summaries/{dag_id}",
        ] {
            assert!(paths.contains(&path), "{path} is not registered");
        }
        let methods: Vec<(String, String)> = ServerFunction::collect()
            .iter()
            .filter(|function| function.path().starts_with("/ui/api/detail/"))
            .map(|function| (function.method().to_string(), function.path().to_string()))
            .collect();
        assert!(methods.contains(&(
            "PATCH".to_string(),
            "/ui/api/detail/dag/{dag_id}".to_string()
        )));
        assert!(methods.contains(&(
            "POST".to_string(),
            "/ui/api/detail/dag/{dag_id}/runs".to_string()
        )));
    }
}
