//! `/ui/api/detail/dag/*`: the reads of the Dag page family behind RT-05/06/07/11.
//!
//! Sources (Apache Airflow 3.4.0):
//! - `pages/Dag/Tasks/Tasks.tsx` reads `GET /api/v2/dags/{dag_id}/tasks`.
//! - `pages/Dag/Overview/Overview.tsx` reads the wildcard run's task instances
//!   (`dagRunId: "~"`) for the failed-task count and the slowest-task chart, the Dag runs for the
//!   failed-run count, the grid runs for the duration chart and `/assets/events` for the created
//!   asset events.
//! - `pages/Dag/Header.tsx` reads the latest run through the run list ordered by `run_after`.
//!
//! Every read calls `airflow-api-core` in process (ADR-118) with the caller's `DAGs` read.

use dioxus::prelude::*;
use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::data::key::QueryKey;

/// Generated operation names, used for cache identity and invalidation.
pub const DAG_TASKS: &str = "TaskServiceGetTasks";
pub const DAG_TASK_INSTANCES: &str = "TaskInstanceServiceGetTaskInstances";
pub const DAG_RUNS: &str = "DagRunServiceGetDagRuns";
pub const ASSET_EVENTS: &str = "AssetServiceGetAssetEvents";

/// `TaskResponse` fields the Tasks tab renders (`datamodels/tasks.py`).
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct TaskRow {
    pub task_id: String,
    #[serde(default)]
    pub task_display_name: Option<String>,
    #[serde(default)]
    pub operator_name: Option<String>,
    #[serde(default)]
    pub trigger_rule: Option<String>,
    #[serde(default)]
    pub retries: f64,
    #[serde(default)]
    pub is_mapped: bool,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct TaskCollection {
    pub tasks: Vec<TaskRow>,
    pub total_entries: i64,
}

/// `TaskInstanceResponse` fields the Overview charts read (`datamodels/task_instances.py`).
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct TaskInstanceRow {
    pub task_id: String,
    pub dag_id: String,
    pub dag_run_id: String,
    #[serde(default)]
    pub map_index: i32,
    #[serde(default)]
    pub rendered_map_index: Option<String>,
    #[serde(default)]
    pub task_display_name: Option<String>,
    #[serde(default)]
    pub run_after: Option<String>,
    #[serde(default)]
    pub logical_date: Option<String>,
    #[serde(default)]
    pub queued_when: Option<String>,
    #[serde(default)]
    pub start_date: Option<String>,
    #[serde(default)]
    pub end_date: Option<String>,
    #[serde(default)]
    pub duration: Option<f64>,
    #[serde(default)]
    pub state: Option<String>,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct TaskInstanceCollection {
    pub task_instances: Vec<TaskInstanceRow>,
    pub total_entries: i64,
}

/// `AssetEventResponse` fields the Overview card renders (`datamodels/assets.py:181-230`).
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct AssetEventRow {
    pub id: i64,
    pub asset_id: i64,
    #[serde(default)]
    pub name: Option<String>,
    #[serde(default)]
    pub uri: Option<String>,
    pub timestamp: String,
    #[serde(default)]
    pub source_dag_id: Option<String>,
    #[serde(default)]
    pub source_run_id: Option<String>,
    #[serde(default)]
    pub source_task_id: Option<String>,
    #[serde(default)]
    pub source_map_index: i32,
    #[serde(default)]
    pub source_region_id: Option<String>,
    #[serde(default)]
    pub source_region_index: Option<i32>,
    #[serde(default)]
    pub partition_key: Option<String>,
    #[serde(default)]
    pub extra: Option<Value>,
    #[serde(default)]
    pub created_dagruns: Vec<AssetEventDagRun>,
}

/// `DagRunAssetReference`: the run an asset event created, and whether it triggered it.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct AssetEventDagRun {
    pub dag_id: String,
    pub run_id: String,
    #[serde(default)]
    pub state: Option<String>,
    #[serde(default)]
    pub logical_date: Option<String>,
    #[serde(default)]
    pub triggering: bool,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct AssetEventCollection {
    pub asset_events: Vec<AssetEventRow>,
    pub total_entries: i64,
}

pub fn tasks_key(dag_id: &str) -> QueryKey {
    QueryKey::new(DAG_TASKS).param("dag_id", dag_id)
}

pub fn task_instances_key(dag_id: &str, query: &str) -> QueryKey {
    QueryKey::new(DAG_TASK_INSTANCES)
        .param("dag_id", dag_id)
        .param("query", query)
}

pub fn dag_runs_key(dag_id: &str, query: &str) -> QueryKey {
    QueryKey::new(DAG_RUNS)
        .param("dag_id", dag_id)
        .param("query", query)
}

pub fn asset_events_key(dag_id: &str, query: &str) -> QueryKey {
    QueryKey::new(ASSET_EVENTS)
        .param("dag_id", dag_id)
        .param("query", query)
}

/// `GET /api/v2/dags/{dag_id}/tasks`.
#[get("/ui/api/detail/dag/{dag_id}/tasks")]
pub async fn tasks(dag_id: String) -> Result<TaskCollection, ServerFnError> {
    #[cfg(feature = "server")]
    {
        use crate::data::{auth, server_fns};

        auth::require_one_dag("GET", &dag_id, &[auth::Entity::Task]).await?;
        let body = airflow_api_core::ui::detail::dag_tasks(&dag_id)
            .await
            .map_err(server_fns::api_error)?;
        serde_json::from_str(&body).map_err(|_| auth::server_error(500, "Internal Server Error"))
    }
    #[cfg(not(feature = "server"))]
    {
        unreachable!("the Dioxus macro replaces the body in the client build")
    }
}

/// `GET /api/v2/dags/{dag_id}/dagRuns/~/taskInstances?…`.
#[get("/ui/api/detail/dag/{dag_id}/task_instances?query")]
pub async fn task_instances(
    dag_id: String,
    query: String,
) -> Result<TaskInstanceCollection, ServerFnError> {
    #[cfg(feature = "server")]
    {
        use crate::data::{auth, server_fns};

        auth::require_one_dag("GET", &dag_id, &[auth::Entity::TaskInstance]).await?;
        let body = airflow_api_core::ui::detail::dag_task_instances(&dag_id, &query)
            .await
            .map_err(server_fns::api_error)?;
        serde_json::from_str(&body).map_err(|_| auth::server_error(500, "Internal Server Error"))
    }
    #[cfg(not(feature = "server"))]
    {
        unreachable!("the Dioxus macro replaces the body in the client build")
    }
}

/// `GET /api/v2/assets/events?source_dag_id={dag_id}&…`.
#[get("/ui/api/detail/dag/{dag_id}/asset_events?query")]
pub async fn asset_events(
    dag_id: String,
    query: String,
) -> Result<AssetEventCollection, ServerFnError> {
    #[cfg(feature = "server")]
    {
        use crate::data::{auth, server_fns};

        auth::require("can_read", "Assets").await?;
        // 3.4.1 `GET /api/v2/assets/events` filters the events by the caller's readable Dags and
        // does not require access to `source_dag_id` itself (`routes/public/assets.py:293-388`).
        let readable = auth::permissions().await?.readable_dags();
        // The panel is the Dag's own events: the scope is not a caller-supplied filter.
        let mut pairs: Vec<(String, String)> = form_urlencoded::parse(query.as_bytes())
            .filter(|(key, _)| key.as_ref() != "source_dag_id")
            .map(|(key, value)| (key.into_owned(), value.into_owned()))
            .collect();
        pairs.push(("source_dag_id".to_string(), dag_id));
        let query = form_urlencoded::Serializer::new(String::new())
            .extend_pairs(pairs)
            .finish();
        let body = airflow_api_core::ui::detail::dag_asset_events(&query, readable.as_ref())
            .await
            .map_err(server_fns::api_error)?;
        serde_json::from_str(&body).map_err(|_| auth::server_error(500, "Internal Server Error"))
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
    fn every_dag_page_read_is_registered() {
        let paths: Vec<&str> = ServerFunction::collect()
            .iter()
            .map(|function| function.path())
            .collect();
        for path in [
            "/ui/api/detail/dag/{dag_id}/tasks",
            "/ui/api/detail/dag/{dag_id}/task_instances",
            "/ui/api/detail/dag/{dag_id}/asset_events",
        ] {
            assert!(paths.contains(&path), "{path} is not registered");
        }
    }
}
