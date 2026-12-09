//! `/ui/api/task_instance/*`: the reads of the RT-13 shell and the RT-15 details tab.
//!
//! Sources (Apache Airflow 3.4.0):
//! - `pages/TaskInstance/Header.tsx` reads the task instance, its note and its loop summary;
//! - `pages/TaskInstance/Details.tsx` reads the selected try, the try list, the operator extra
//!   links and the blocking dependencies.
//!
//! Every read calls `airflow-api-core` in process (ADR-118) with the caller's `DAGs` read. Loop
//! context is not ported (ADR: loops are not a native capability yet), so `loop_iteration` is not
//! surfaced here; the UI DTO keeps it for the wire shape.

use dioxus::prelude::*;
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;

use airflow_ui_api::dto::runs::{DagVersionResponse, TaskInstanceResponse};

use crate::data::key::QueryKey;

/// Generated operation names, used for cache identity and invalidation.
pub const TASK_INSTANCE: &str = "TaskInstanceServiceGetMappedTaskInstance";
pub const TASK_INSTANCE_TRIES: &str = "TaskInstanceServiceGetMappedTaskInstanceTries";
pub const TASK_INSTANCE_TRY: &str = "TaskInstanceServiceGetTaskInstanceTryDetails";
pub const TASK_INSTANCE_DEPENDENCIES: &str = "TaskInstanceServiceGetTaskInstanceDependencies";
pub const TASK_INSTANCE_LINKS: &str = "TaskInstanceServiceGetExtraLinks";
pub const TASK_INSTANCE_HITL: &str = "TaskInstanceServiceGetHitlDetails";
pub const TASK_INSTANCE_LOGS: &str = "TaskInstanceServiceGetLog";

/// `TaskInstanceHistoryResponse` fields the details tab renders (`datamodels/task_instance_history.py`).
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct TaskTry {
    pub id: String,
    pub task_id: String,
    pub dag_id: String,
    pub dag_run_id: String,
    #[serde(default)]
    pub map_index: i32,
    #[serde(default)]
    pub start_date: Option<String>,
    #[serde(default)]
    pub end_date: Option<String>,
    #[serde(default)]
    pub duration: Option<f64>,
    #[serde(default)]
    pub state: Option<String>,
    pub try_number: i32,
    pub max_tries: i32,
    #[serde(default)]
    pub task_display_name: Option<String>,
    #[serde(default)]
    pub dag_display_name: Option<String>,
    #[serde(default)]
    pub hostname: Option<String>,
    #[serde(default)]
    pub unixname: Option<String>,
    #[serde(default)]
    pub pool: Option<String>,
    #[serde(default)]
    pub queue: Option<String>,
    #[serde(default)]
    pub priority_weight: Option<i32>,
    #[serde(default)]
    pub operator_name: Option<String>,
    #[serde(default)]
    pub queued_when: Option<String>,
    #[serde(default)]
    pub scheduled_when: Option<String>,
    #[serde(default)]
    pub pid: Option<i32>,
    #[serde(default)]
    pub executor_config: Option<String>,
    #[serde(default)]
    pub dag_version: Option<DagVersionResponse>,
    #[serde(default)]
    pub state_reason: Option<String>,
    #[serde(default)]
    pub retry_at: Option<String>,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct TaskTryCollection {
    pub task_instances: Vec<TaskTry>,
    pub total_entries: i64,
}

/// The two counts the tab strip needs from `useRequiredActionTabs.ts`.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct TaskHitl {
    pub total_entries: i64,
    pub pending_actions: i64,
}

/// `TaskDependencyCollectionResponse` (`datamodels/task_instance.py`).
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct TaskDependency {
    pub name: String,
    pub reason: String,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct TaskDependencies {
    pub dependencies: Vec<TaskDependency>,
}

/// `ExtraLinkCollectionResponse`: the operator links by label; a null URL renders nothing.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct TaskLinks {
    pub extra_links: BTreeMap<String, Option<String>>,
}

pub fn task_instance_key(dag_id: &str, run_id: &str, task_id: &str, map_index: i64) -> QueryKey {
    QueryKey::new(TASK_INSTANCE)
        .param("dag_id", dag_id)
        .param("dag_run_id", run_id)
        .param("task_id", task_id)
        .param("map_index", map_index)
}

pub fn tries_key(dag_id: &str, run_id: &str, task_id: &str, map_index: i64) -> QueryKey {
    QueryKey::new(TASK_INSTANCE_TRIES)
        .param("dag_id", dag_id)
        .param("dag_run_id", run_id)
        .param("task_id", task_id)
        .param("map_index", map_index)
}

pub fn try_key(
    dag_id: &str,
    run_id: &str,
    task_id: &str,
    try_number: i32,
    map_index: i64,
) -> QueryKey {
    QueryKey::new(TASK_INSTANCE_TRY)
        .param("dag_id", dag_id)
        .param("dag_run_id", run_id)
        .param("task_id", task_id)
        .param("try_number", try_number)
        .param("map_index", map_index)
}

pub fn dependencies_key(dag_id: &str, run_id: &str, task_id: &str, map_index: i64) -> QueryKey {
    QueryKey::new(TASK_INSTANCE_DEPENDENCIES)
        .param("dag_id", dag_id)
        .param("dag_run_id", run_id)
        .param("task_id", task_id)
        .param("map_index", map_index)
}

pub fn hitl_key(dag_id: &str, run_id: &str, task_id: &str) -> QueryKey {
    QueryKey::new(TASK_INSTANCE_HITL)
        .param("dag_id", dag_id)
        .param("dag_run_id", run_id)
        .param("task_id", task_id)
}

pub fn links_key(
    dag_id: &str,
    run_id: &str,
    task_id: &str,
    try_number: i32,
    map_index: i64,
) -> QueryKey {
    QueryKey::new(TASK_INSTANCE_LINKS)
        .param("dag_id", dag_id)
        .param("dag_run_id", run_id)
        .param("task_id", task_id)
        .param("try_number", try_number)
        .param("map_index", map_index)
}

pub fn logs_key(
    dag_id: &str,
    run_id: &str,
    task_id: &str,
    try_number: u32,
    map_index: i64,
) -> QueryKey {
    QueryKey::new(TASK_INSTANCE_LOGS)
        .param("dag_id", dag_id)
        .param("dag_run_id", run_id)
        .param("task_id", task_id)
        .param("try_number", try_number)
        .param("map_index", map_index)
}

/// `GET /api/v2/dags/{dag_id}/dagRuns/{dag_run_id}/taskInstances/{task_id}/{map_index}`.
#[get("/ui/api/task_instance/{dag_id}/{run_id}/{task_id}?map_index")]
pub async fn task_instance(
    dag_id: String,
    run_id: String,
    task_id: String,
    map_index: i64,
) -> Result<TaskInstanceResponse, ServerFnError> {
    #[cfg(feature = "server")]
    {
        use crate::data::{auth, server_fns};

        auth::require("can_read", "DAGs").await?;
        let body = airflow_api_core::ui::detail::task_instance_record(
            &dag_id, &run_id, &task_id, map_index as i32,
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

/// `GET /api/v2/dags/{dag_id}/dagRuns/{dag_run_id}/taskInstances/{task_id}/tries`.
#[get("/ui/api/task_instance/{dag_id}/{run_id}/{task_id}/tries?map_index")]
pub async fn task_instance_tries(
    dag_id: String,
    run_id: String,
    task_id: String,
    map_index: i64,
) -> Result<TaskTryCollection, ServerFnError> {
    #[cfg(feature = "server")]
    {
        use crate::data::{auth, server_fns};

        auth::require("can_read", "DAGs").await?;
        let body = airflow_api_core::ui::detail::task_instance_tries(
            &dag_id,
            &run_id,
            &task_id,
            map_index as i32,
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

/// `GET /api/v2/dags/{dag_id}/dagRuns/{dag_run_id}/taskInstances/{task_id}/tries/{try_number}`.
#[get("/ui/api/task_instance/{dag_id}/{run_id}/{task_id}/try/{try_number}?map_index")]
pub async fn task_instance_try(
    dag_id: String,
    run_id: String,
    task_id: String,
    try_number: i32,
    map_index: i64,
) -> Result<TaskTry, ServerFnError> {
    #[cfg(feature = "server")]
    {
        use crate::data::{auth, server_fns};

        auth::require("can_read", "DAGs").await?;
        let body = airflow_api_core::ui::detail::task_instance_try(
            &dag_id,
            &run_id,
            &task_id,
            try_number,
            map_index as i32,
        )
        .await
        .map_err(server_fns::api_error)?
        .ok_or_else(|| {
            auth::server_error(
                404,
                format!("The Task Instance try `{try_number}` was not found"),
            )
        })?;
        serde_json::from_str(&body).map_err(|_| auth::server_error(500, "Internal Server Error"))
    }
    #[cfg(not(feature = "server"))]
    {
        unreachable!("the Dioxus macro replaces the body in the client build")
    }
}

/// `GET /api/v2/dags/{dag_id}/dagRuns/{dag_run_id}/taskInstances/{task_id}/dependencies`.
#[get("/ui/api/task_instance/{dag_id}/{run_id}/{task_id}/dependencies?map_index")]
pub async fn task_instance_dependencies(
    dag_id: String,
    run_id: String,
    task_id: String,
    map_index: i64,
) -> Result<TaskDependencies, ServerFnError> {
    #[cfg(feature = "server")]
    {
        use crate::data::{auth, server_fns};

        auth::require("can_read", "DAGs").await?;
        let body = airflow_api_core::ui::detail::task_instance_dependencies(
            &dag_id,
            &run_id,
            &task_id,
            map_index as i32,
        )
        .await
        .map_err(server_fns::api_error)?
        .unwrap_or_else(|| r#"{"dependencies":[]}"#.to_string());
        serde_json::from_str(&body).map_err(|_| auth::server_error(500, "Internal Server Error"))
    }
    #[cfg(not(feature = "server"))]
    {
        unreachable!("the Dioxus macro replaces the body in the client build")
    }
}

/// `GET /api/v2/dags/{dag_id}/dagRuns/{dag_run_id}/hitlDetails?task_id=…`.
#[get("/ui/api/task_instance/{dag_id}/{run_id}/{task_id}/hitl")]
pub async fn task_instance_hitl(
    dag_id: String,
    run_id: String,
    task_id: String,
) -> Result<TaskHitl, ServerFnError> {
    #[cfg(feature = "server")]
    {
        use crate::data::{auth, server_fns};

        auth::require("can_read", "DAGs").await?;
        let body = airflow_api_core::ui::detail::task_instance_hitl(&dag_id, &run_id, &task_id)
            .await
            .map_err(server_fns::api_error)?;

        #[derive(Deserialize)]
        struct Collection {
            total_entries: i64,
            #[serde(default)]
            hitl_details: Vec<Detail>,
        }
        #[derive(Deserialize)]
        struct Detail {
            #[serde(default)]
            response_received: bool,
            task_instance: Instance,
        }
        #[derive(Deserialize)]
        struct Instance {
            #[serde(default)]
            state: Option<String>,
        }

        let collection: Collection = serde_json::from_str(&body)
            .map_err(|_| auth::server_error(500, "Internal Server Error"))?;
        let pending_actions = collection
            .hitl_details
            .iter()
            .filter(|detail| {
                !detail.response_received
                    && matches!(
                        detail.task_instance.state.as_deref(),
                        Some("deferred") | Some("awaiting_input")
                    )
            })
            .count() as i64;
        Ok(TaskHitl {
            total_entries: collection.total_entries,
            pending_actions,
        })
    }
    #[cfg(not(feature = "server"))]
    {
        unreachable!("the Dioxus macro replaces the body in the client build")
    }
}

/// `GET /api/v2/dags/{dag_id}/dagRuns/{dag_run_id}/taskInstances/{task_id}/links`.
#[get("/ui/api/task_instance/{dag_id}/{run_id}/{task_id}/links?try_number&map_index")]
pub async fn task_instance_links(
    dag_id: String,
    run_id: String,
    task_id: String,
    try_number: i32,
    map_index: i64,
) -> Result<TaskLinks, ServerFnError> {
    #[cfg(feature = "server")]
    {
        use crate::data::{auth, server_fns};

        auth::require("can_read", "DAGs").await?;
        let body = airflow_api_core::ui::detail::task_instance_extra_links(
            &dag_id,
            &run_id,
            &task_id,
            try_number,
            map_index as i32,
        )
        .await
        .map_err(server_fns::api_error)?;
        match body {
            Some(body) => {
                #[derive(Deserialize)]
                struct Links {
                    extra_links: BTreeMap<String, Option<String>>,
                }
                let links: Links = serde_json::from_str(&body)
                    .map_err(|_| auth::server_error(500, "Internal Server Error"))?;
                Ok(TaskLinks {
                    extra_links: links.extra_links,
                })
            }
            None => Ok(TaskLinks {
                extra_links: BTreeMap::new(),
            }),
        }
    }
    #[cfg(not(feature = "server"))]
    {
        unreachable!("the Dioxus macro replaces the body in the client build")
    }
}

/// `GET /api/v2/dags/{dag_id}/dagRuns/{dag_run_id}/taskInstances/{task_id}/logs/{try_number}`.
///
/// The log body is JSON (`{"content": [...], "continuation_token": null}`) and is parsed by
/// `airflow-ui-widgets::logs::parse_content`, which also accepts the reference's NDJSON shape.
#[get("/ui/api/task_instance/{dag_id}/{run_id}/{task_id}/logs/{try_number}?map_index")]
pub async fn task_instance_logs(
    dag_id: String,
    run_id: String,
    task_id: String,
    try_number: i32,
    map_index: i64,
) -> Result<String, ServerFnError> {
    #[cfg(feature = "server")]
    {
        use crate::data::{auth, server_fns};

        auth::require("can_read", "DAGs").await?;
        airflow_api_core::ui::detail::task_instance_logs(
            &dag_id,
            &run_id,
            &task_id,
            try_number,
            map_index as i32,
        )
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
    fn every_task_instance_read_is_registered() {
        let paths: Vec<&str> = ServerFunction::collect()
            .iter()
            .map(|function| function.path())
            .collect();
        for path in [
            "/ui/api/task_instance/{dag_id}/{run_id}/{task_id}",
            "/ui/api/task_instance/{dag_id}/{run_id}/{task_id}/tries",
            "/ui/api/task_instance/{dag_id}/{run_id}/{task_id}/try/{try_number}",
            "/ui/api/task_instance/{dag_id}/{run_id}/{task_id}/dependencies",
            "/ui/api/task_instance/{dag_id}/{run_id}/{task_id}/hitl",
            "/ui/api/task_instance/{dag_id}/{run_id}/{task_id}/links",
            "/ui/api/task_instance/{dag_id}/{run_id}/{task_id}/logs/{try_number}",
        ] {
            assert!(paths.contains(&path), "{path} is not registered");
        }
    }
}
