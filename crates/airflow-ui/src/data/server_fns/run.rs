//! `/ui/api/dag_run/*`: the reads of the Dag run detail page (RT-12).
//!
//! Sources (Apache Airflow 3.4.0):
//! - `pages/Run/{Run,Header,Details,AssetEvents,Callbacks}.tsx` and
//!   `layouts/Details/DetailsLayout.tsx`, which read the run, its duration statistics, the
//!   upstream asset events while the run is asset-triggered, the deadline callbacks and each
//!   callback's log.
//!
//! Every read calls `airflow-api-core` in process (ADR-118) with the caller's `DAGs` read. The
//! run record is the full [`DagRunResponse`], unlike the shell's [`crate::data::detail::DagRunSummary`]
//! subset: the page header and the details table render every field.

use airflow_ui_api::dto::runs::DagRunResponse;
use dioxus::prelude::*;
use serde::{Deserialize, Serialize};

use crate::data::key::QueryKey;
use crate::data::server_fns::dag::AssetEventCollection;

/// Generated operation names, used for cache identity and invalidation. The run page caches the
/// full `DagRunResponse` under its own key: the shell caches the `DagRunSummary` subset under the
/// generated `DagRunServiceGetDagRun` name, and one cache key cannot hold both types.
pub const DAG_RUN: &str = "DagRunServiceGetDagRunDetail";
pub const DAG_RUN_STATS: &str = "DagRunServiceGetDagRunStats";
pub const UPSTREAM_ASSET_EVENTS: &str = "DagRunServiceGetUpstreamAssetEvents";
pub const CALLBACK_LOGS: &str = "DeadlineServiceGetCallbackLogs";

/// `DagRunStatsResponse` (`datamodels/ui/dag_runs.py:52-56`).
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct DagRunStats {
    #[serde(default)]
    pub duration: Option<DurationStats>,
}

/// `DurationStats` (`datamodels/ui/dag_runs.py:44-50`).
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct DurationStats {
    pub mean: f64,
    #[serde(default)]
    pub mode: Option<f64>,
    pub p50: f64,
    pub p90: f64,
    pub p95: f64,
    pub p99: f64,
}

/// `TaskInstancesLogResponse` reduced to the lines the viewer renders.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct CallbackLogs {
    pub content: Vec<String>,
}

pub fn dag_run_key(dag_id: &str, run_id: &str) -> QueryKey {
    QueryKey::new(DAG_RUN)
        .param("dag_id", dag_id)
        .param("dag_run_id", run_id)
}

pub fn dag_run_stats_key(dag_id: &str, run_id: &str) -> QueryKey {
    QueryKey::new(DAG_RUN_STATS)
        .param("dag_id", dag_id)
        .param("dag_run_id", run_id)
}

pub fn upstream_asset_events_key(dag_id: &str, run_id: &str) -> QueryKey {
    QueryKey::new(UPSTREAM_ASSET_EVENTS)
        .param("dag_id", dag_id)
        .param("dag_run_id", run_id)
}

pub fn callback_logs_key(dag_id: &str, run_id: &str, callback_id: &str) -> QueryKey {
    QueryKey::new(CALLBACK_LOGS)
        .param("dag_id", dag_id)
        .param("dag_run_id", run_id)
        .param("callback_id", callback_id)
}

/// `GET /api/v2/dags/{dag_id}/dagRuns/{dag_run_id}`.
#[get("/ui/api/dag_run/{dag_id}/{run_id}")]
pub async fn dag_run(dag_id: String, run_id: String) -> Result<DagRunResponse, ServerFnError> {
    #[cfg(feature = "server")]
    {
        use crate::data::{auth, server_fns};

        auth::require_one_dag("GET", &dag_id, &[auth::Entity::Run]).await?;
        let body = airflow_api_core::ui::run::dag_run(&dag_id, &run_id)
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

/// `GET /ui/dags/{dag_id}/dagRuns/{dag_run_id}/stats`.
#[get("/ui/api/dag_run/{dag_id}/{run_id}/stats")]
pub async fn dag_run_stats(dag_id: String, run_id: String) -> Result<DagRunStats, ServerFnError> {
    #[cfg(feature = "server")]
    {
        use crate::data::{auth, server_fns};

        auth::require_one_dag("GET", &dag_id, &[auth::Entity::Run]).await?;
        let body = airflow_api_core::ui::run::dag_run_stats(&dag_id, &run_id)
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

/// `GET /api/v2/dags/{dag_id}/dagRuns/{dag_run_id}/upstreamAssetEvents`.
#[get("/ui/api/dag_run/{dag_id}/{run_id}/upstream_asset_events")]
pub async fn upstream_asset_events(
    dag_id: String,
    run_id: String,
) -> Result<AssetEventCollection, ServerFnError> {
    #[cfg(feature = "server")]
    {
        use crate::data::{auth, server_fns};

        auth::require("can_read", "Assets").await?;
        let readable =
            auth::require_dag_access("GET", Some(&dag_id), &[airflow_fab::authorize::Entity::Run])
                .await?
                .readable_dags();
        let body = airflow_api_core::ui::run::upstream_asset_events(
            &dag_id,
            &run_id,
            readable.as_ref(),
        )
        .await
        .map_err(server_fns::api_error)?
        .ok_or_else(|| {
            auth::server_error(
                404,
                format!("The DagRun with dag_id: `{dag_id}` and run_id: `{run_id}` was not found"),
            )
        })?;
        serde_json::from_str(&body).map_err(|_| auth::server_error(500, "Internal Server Error"))
    }
    #[cfg(not(feature = "server"))]
    {
        unreachable!("the Dioxus macro replaces the body in the client build")
    }
}

/// `GET /ui/dags/{dag_id}/dagRuns/{dag_run_id}/callbacks/{callback_id}/logs`.
#[get("/ui/api/dag_run/{dag_id}/{run_id}/callbacks/{callback_id}/logs")]
pub async fn callback_logs(
    dag_id: String,
    run_id: String,
    callback_id: String,
) -> Result<CallbackLogs, ServerFnError> {
    #[cfg(feature = "server")]
    {
        use crate::data::{auth, server_fns};

        auth::require_dag_or_wildcard("GET", &dag_id, &[auth::Entity::TaskLogs]).await?;
        let lines = airflow_api_core::ui::run::callback_logs(&dag_id, &run_id, &callback_id)
            .await
            .map_err(server_fns::api_error)?
            .ok_or_else(|| {
                auth::server_error(
                    404,
                    format!(
                        "Callback `{callback_id}` with a deadline for DagRun `{run_id}` of Dag `{dag_id}` was not found"
                    ),
                )
            })?;
        Ok(CallbackLogs { content: lines })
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
    fn every_run_page_read_is_registered() {
        let paths: Vec<&str> = ServerFunction::collect()
            .iter()
            .map(|function| function.path())
            .collect();
        for path in [
            "/ui/api/dag_run/{dag_id}/{run_id}",
            "/ui/api/dag_run/{dag_id}/{run_id}/stats",
            "/ui/api/dag_run/{dag_id}/{run_id}/upstream_asset_events",
            "/ui/api/dag_run/{dag_id}/{run_id}/callbacks/{callback_id}/logs",
        ] {
            assert!(paths.contains(&path), "{path} is not registered");
        }
    }
}
