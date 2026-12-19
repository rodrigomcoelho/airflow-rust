//! `/ui/api/task_instance/*`: the reads of the RT-13 shell and the RT-15 details tab.
//!
//! Sources (Apache Airflow 3.4.0):
//! - `pages/TaskInstance/Header.tsx` reads the task instance, its note and its loop summary;
//! - `pages/TaskInstance/Details.tsx` reads the selected try, the try list, the operator extra
//!   links and the blocking dependencies.
//!
//! Every read calls `airflow-api-core` in process (ADR-118) with the caller's `DAGs` read. Loop
//! metadata (`loop_iteration`/`in_loop`) comes from `airflow-dags`' coordinate resolver.

use dioxus::prelude::*;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::collections::BTreeMap;

use airflow_ui_api::dto::runs::{DagVersionResponse, LoopIterationResponse, TaskInstanceResponse};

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
    pub region_id: Option<String>,
    #[serde(default)]
    pub region_index: Option<i32>,
    #[serde(default)]
    pub loop_iteration: Option<LoopIterationResponse>,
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
    pub note: Option<String>,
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

/// The public `map_index` the reference exposes. A row in a loop pass sits in a dynamic region
/// that belongs to the loop, not to the task's own expansion, so the record stores its iteration
/// index while the public API reports `-1` (`public_map_index_expression`).
pub fn effective_map_index(instance: &TaskInstanceResponse) -> i32 {
    if instance.map_index > -1
        && instance.region_id.is_some()
        && instance.rendered_map_index.is_none()
    {
        -1
    } else {
        instance.map_index
    }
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

pub fn tries_key(
    dag_id: &str,
    run_id: &str,
    task_id: &str,
    map_index: i64,
    region: &str,
) -> QueryKey {
    QueryKey::new(TASK_INSTANCE_TRIES)
        .param("dag_id", dag_id)
        .param("dag_run_id", run_id)
        .param("task_id", task_id)
        .param("map_index", map_index)
        .param("region", region)
}

pub fn try_key(
    dag_id: &str,
    run_id: &str,
    task_id: &str,
    try_number: i32,
    map_index: i64,
    region: &str,
) -> QueryKey {
    QueryKey::new(TASK_INSTANCE_TRY)
        .param("dag_id", dag_id)
        .param("dag_run_id", run_id)
        .param("task_id", task_id)
        .param("try_number", try_number)
        .param("map_index", map_index)
        .param("region", region)
}

pub fn dependencies_key(
    dag_id: &str,
    run_id: &str,
    task_id: &str,
    map_index: i64,
    region: &str,
) -> QueryKey {
    QueryKey::new(TASK_INSTANCE_DEPENDENCIES)
        .param("dag_id", dag_id)
        .param("dag_run_id", run_id)
        .param("task_id", task_id)
        .param("map_index", map_index)
        .param("region", region)
}

pub fn hitl_key(dag_id: &str, run_id: &str, task_id: &str, query: &str) -> QueryKey {
    QueryKey::new(TASK_INSTANCE_HITL)
        .param("dag_id", dag_id)
        .param("dag_run_id", run_id)
        .param("task_id", task_id)
        .param("query", query)
}

pub fn links_key(
    dag_id: &str,
    run_id: &str,
    task_id: &str,
    try_number: i32,
    map_index: i64,
    region: &str,
) -> QueryKey {
    QueryKey::new(TASK_INSTANCE_LINKS)
        .param("dag_id", dag_id)
        .param("dag_run_id", run_id)
        .param("task_id", task_id)
        .param("try_number", try_number)
        .param("map_index", map_index)
        .param("region", region)
}

pub fn logs_key(
    dag_id: &str,
    run_id: &str,
    task_id: &str,
    try_number: u32,
    map_index: i64,
    region: &str,
) -> QueryKey {
    QueryKey::new(TASK_INSTANCE_LOGS)
        .param("dag_id", dag_id)
        .param("dag_run_id", run_id)
        .param("task_id", task_id)
        .param("try_number", try_number)
        .param("map_index", map_index)
        .param("region", region)
}

/// `GET /api/v2/dags/{dag_id}/dagRuns/{dag_run_id}/taskInstances/{task_id}/{map_index}`.
#[get("/ui/api/task_instance/{dag_id}/{run_id}/{task_id}?map_index&region")]
pub async fn task_instance(
    dag_id: String,
    run_id: String,
    task_id: String,
    map_index: i64,
    region: String,
) -> Result<TaskInstanceResponse, ServerFnError> {
    #[cfg(feature = "server")]
    {
        use crate::data::{auth, server_fns};

        auth::require_one_dag("GET", &dag_id, &[auth::Entity::TaskInstance]).await?;
        let body = airflow_api_core::ui::detail::task_instance_record(
            &dag_id, &run_id, &task_id, map_index as i32, &region,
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
        let mut instance: TaskInstanceResponse = serde_json::from_str(&body)
            .map_err(|_| auth::server_error(500, "Internal Server Error"))?;
        instance.map_index = effective_map_index(&instance);
        Ok(instance)
    }
    #[cfg(not(feature = "server"))]
    {
        unreachable!("the Dioxus macro replaces the body in the client build")
    }
}

/// `GET /api/v2/dags/{dag_id}/dagRuns/{dag_run_id}/taskInstances/{task_id}/tries`.
#[get("/ui/api/task_instance/{dag_id}/{run_id}/{task_id}/tries?map_index&region")]
pub async fn task_instance_tries(
    dag_id: String,
    run_id: String,
    task_id: String,
    map_index: i64,
    region: String,
) -> Result<TaskTryCollection, ServerFnError> {
    #[cfg(feature = "server")]
    {
        use crate::data::{auth, server_fns};

        auth::require_one_dag("GET", &dag_id, &[auth::Entity::TaskInstance]).await?;
        let body = airflow_api_core::ui::detail::task_instance_tries(
            &dag_id,
            &run_id,
            &task_id,
            map_index as i32,
            &region,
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
#[get("/ui/api/task_instance/{dag_id}/{run_id}/{task_id}/try/{try_number}?map_index&region")]
pub async fn task_instance_try(
    dag_id: String,
    run_id: String,
    task_id: String,
    try_number: i32,
    map_index: i64,
    region: String,
) -> Result<TaskTry, ServerFnError> {
    #[cfg(feature = "server")]
    {
        use crate::data::{auth, server_fns};

        auth::require_one_dag("GET", &dag_id, &[auth::Entity::TaskInstance]).await?;
        let body = airflow_api_core::ui::detail::task_instance_try(
            &dag_id,
            &run_id,
            &task_id,
            try_number,
            map_index as i32,
            &region,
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
#[get("/ui/api/task_instance/{dag_id}/{run_id}/{task_id}/dependencies?map_index&region")]
pub async fn task_instance_dependencies(
    dag_id: String,
    run_id: String,
    task_id: String,
    map_index: i64,
    region: String,
) -> Result<TaskDependencies, ServerFnError> {
    #[cfg(feature = "server")]
    {
        use crate::data::{auth, server_fns};

        auth::require_dag_or_wildcard("GET", &dag_id, &[auth::Entity::TaskInstance]).await?;
        let body = airflow_api_core::ui::detail::task_instance_dependencies(
            &dag_id,
            &run_id,
            &task_id,
            map_index as i32,
            &region,
        )
        .await
        .map_err(server_fns::api_error)?;
        let Some(body) = body else {
            if !auth::multi_team_simple() {
                return serde_json::from_str(r#"{"dependencies":[]}"#)
                    .map_err(|_| auth::server_error(500, "Internal Server Error"));
            }
            return Err(auth::server_error(
                404,
                format!(
                    "The Task Instance with dag_id: `{dag_id}`, run_id: `{run_id}`, task_id: `{task_id}` and map_index: `{map_index}` was not found"
                ),
            ));
        };
        serde_json::from_str(&body).map_err(|_| auth::server_error(500, "Internal Server Error"))
    }
    #[cfg(not(feature = "server"))]
    {
        unreachable!("the Dioxus macro replaces the body in the client build")
    }
}

/// `GET /api/v2/dags/{dag_id}/dagRuns/{dag_run_id}/hitlDetails?task_id=…`; `query` adds the exact coordinate.
#[get("/ui/api/task_instance/{dag_id}/{run_id}/{task_id}/hitl?query")]
pub async fn task_instance_hitl(
    dag_id: String,
    run_id: String,
    task_id: String,
    query: String,
) -> Result<TaskHitl, ServerFnError> {
    #[cfg(feature = "server")]
    {
        use crate::data::{auth, server_fns};

        let permissions = auth::require_dag_or_wildcard(
            "GET",
            &dag_id,
            &[auth::Entity::HitlDetail, auth::Entity::TaskInstance],
        )
        .await?;
        let readable = permissions.readable_dags();
        let body = airflow_api_core::ui::detail::task_instance_hitl(
            &dag_id,
            &run_id,
            &task_id,
            &query,
            readable.as_ref(),
        )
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
#[get("/ui/api/task_instance/{dag_id}/{run_id}/{task_id}/links?try_number&map_index&region")]
pub async fn task_instance_links(
    dag_id: String,
    run_id: String,
    task_id: String,
    try_number: i32,
    map_index: i64,
    region: String,
) -> Result<TaskLinks, ServerFnError> {
    #[cfg(feature = "server")]
    {
        use crate::data::{auth, server_fns};

        auth::require_one_dag("GET", &dag_id, &[auth::Entity::TaskInstance]).await?;
        let body = airflow_api_core::ui::detail::task_instance_extra_links(
            &dag_id,
            &run_id,
            &task_id,
            try_number,
            map_index as i32,
            &region,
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
#[get("/ui/api/task_instance/{dag_id}/{run_id}/{task_id}/logs/{try_number}?map_index&region")]
pub async fn task_instance_logs(
    dag_id: String,
    run_id: String,
    task_id: String,
    try_number: i32,
    map_index: i64,
    region: String,
) -> Result<String, ServerFnError> {
    #[cfg(feature = "server")]
    {
        use crate::data::{auth, server_fns};

        auth::require_one_dag("GET", &dag_id, &[auth::Entity::TaskLogs]).await?;
        airflow_api_core::ui::detail::task_instance_logs(
            &dag_id,
            &run_id,
            &task_id,
            try_number,
            map_index as i32,
            &region,
        )
        .await
        .map_err(server_fns::api_error)
    }
    #[cfg(not(feature = "server"))]
    {
        unreachable!("the Dioxus macro replaces the body in the client build")
    }
}

// --- RT-16/RT-17/RT-18: the task-instance tabs ---------------------------------------------

pub const TASK_INSTANCE_XCOM: &str = "XcomServiceGetXcomEntries";
pub const TASK_INSTANCE_XCOM_ENTRY: &str = "XcomServiceGetXcomEntry";
pub const TASK_INSTANCE_ASSET_EVENTS: &str = "AssetServiceGetAssetEvents";
pub const TASK_INSTANCE_HITL_TRY: &str = "TaskInstanceServiceGetHitlDetailTryDetail";
pub const TASK_STATE_STORE: &str = "TaskStateStoreServiceListTaskStateStore";
pub const TASK_STATE_STORE_ENTRY: &str = "TaskStateStoreServiceGetTaskStateStore";

/// `XComResponse` (`datamodels/xcom.py:22-38`), the list row.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct TaskXComEntry {
    pub key: String,
    #[serde(default)]
    pub timestamp: Option<String>,
    #[serde(default)]
    pub logical_date: Option<String>,
    #[serde(default)]
    pub map_index: i32,
    pub task_id: String,
    pub dag_id: String,
    pub run_id: String,
    pub dag_display_name: String,
    pub task_display_name: String,
    #[serde(default)]
    pub run_after: Option<String>,
    #[serde(default)]
    pub team_name: Option<String>,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct TaskXComCollection {
    pub xcom_entries: Vec<TaskXComEntry>,
    pub total_entries: i64,
}

/// `XComResponseNative`: the list row plus the stored value.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct TaskXComDetail {
    #[serde(flatten)]
    pub entry: TaskXComEntry,
    #[serde(default)]
    pub value: Value,
}

/// `XComCreateBody`/`XComUpdateBody` flattened with the task-instance coordinates.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct TaskXComCreate {
    pub dag_id: String,
    pub dag_run_id: String,
    pub task_id: String,
    #[serde(default = "default_map_index")]
    pub map_index: i32,
    pub key: String,
    #[serde(default)]
    pub value: Value,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct TaskXComUpdate {
    pub dag_id: String,
    pub dag_run_id: String,
    pub task_id: String,
    #[serde(default = "default_map_index")]
    pub map_index: i32,
    pub key: String,
    #[serde(default)]
    pub value: Value,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct TaskXComDelete {
    pub dag_id: String,
    pub dag_run_id: String,
    pub task_id: String,
    #[serde(default = "default_map_index")]
    pub map_index: i32,
    pub key: String,
}

fn default_map_index() -> i32 {
    -1
}

/// `TaskStateStoreResponse` (`datamodels/task_state_store.py:34-45`).
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct TaskStateStoreEntry {
    pub key: String,
    pub value: Value,
    pub updated_at: String,
    #[serde(default)]
    pub expires_at: Option<String>,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct TaskStateStoreCollection {
    pub task_state_store: Vec<TaskStateStoreEntry>,
    pub total_entries: i64,
}

/// `TaskStateStoreBody`: the value and the expiry union (`null` = never, `"default"` = retention).
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct TaskStateStoreSet {
    pub dag_id: String,
    pub dag_run_id: String,
    pub task_id: String,
    #[serde(default = "default_map_index")]
    pub map_index: i32,
    pub key: String,
    pub value: Value,
    #[serde(default)]
    pub expires_at: Option<Value>,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct TaskStateStoreDelete {
    pub dag_id: String,
    pub dag_run_id: String,
    pub task_id: String,
    #[serde(default = "default_map_index")]
    pub map_index: i32,
    /// `None` clears the whole store (`DELETE …/state-store`).
    #[serde(default)]
    pub key: Option<String>,
}

/// `HITLDetailHistory` with the historical Task Instance fields the form reads.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct TaskHitlTryInstance {
    pub id: String,
    pub task_id: String,
    pub dag_id: String,
    pub dag_run_id: String,
    #[serde(default)]
    pub map_index: i32,
    #[serde(default)]
    pub region_id: Option<String>,
    #[serde(default)]
    pub region_index: Option<i32>,
    #[serde(default)]
    pub state: Option<String>,
    pub try_number: i32,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct TaskHitlTry {
    pub options: Vec<String>,
    pub subject: String,
    #[serde(default)]
    pub body: Option<String>,
    #[serde(default)]
    pub defaults: Option<Vec<String>>,
    #[serde(default)]
    pub multiple: bool,
    #[serde(default)]
    pub params: Value,
    #[serde(default)]
    pub assigned_users: Vec<airflow_ui_api::dto::hitl::HitlUser>,
    #[serde(default)]
    pub created_at: Option<String>,
    #[serde(default)]
    pub responded_by_user: Option<airflow_ui_api::dto::hitl::HitlUser>,
    #[serde(default)]
    pub responded_at: Option<String>,
    #[serde(default)]
    pub chosen_options: Option<Vec<String>>,
    #[serde(default)]
    pub params_input: Value,
    #[serde(default)]
    pub response_received: bool,
    pub task_instance: TaskHitlTryInstance,
}

pub fn xcom_entries_key(dag_id: &str, run_id: &str, task_id: &str, query: &str) -> QueryKey {
    QueryKey::new(TASK_INSTANCE_XCOM)
        .param("dag_id", dag_id)
        .param("dag_run_id", run_id)
        .param("task_id", task_id)
        .param("query", query)
}

pub fn xcom_entry_key(
    dag_id: &str,
    run_id: &str,
    task_id: &str,
    key: &str,
    map_index: i32,
) -> QueryKey {
    QueryKey::new(TASK_INSTANCE_XCOM_ENTRY)
        .param("dag_id", dag_id)
        .param("dag_run_id", run_id)
        .param("task_id", task_id)
        .param("key", key)
        .param("map_index", map_index)
}

pub fn task_state_store_key(dag_id: &str, run_id: &str, task_id: &str, query: &str) -> QueryKey {
    QueryKey::new(TASK_STATE_STORE)
        .param("dag_id", dag_id)
        .param("dag_run_id", run_id)
        .param("task_id", task_id)
        .param("query", query)
}

pub fn hitl_try_key(
    dag_id: &str,
    run_id: &str,
    task_id: &str,
    map_index: i32,
    try_number: i32,
    query: &str,
) -> QueryKey {
    QueryKey::new(TASK_INSTANCE_HITL_TRY)
        .param("dag_id", dag_id)
        .param("dag_run_id", run_id)
        .param("task_id", task_id)
        .param("map_index", map_index)
        .param("try_number", try_number)
        .param("query", query)
}

pub fn asset_events_key(dag_id: &str, run_id: &str, task_id: &str, query: &str) -> QueryKey {
    QueryKey::new(TASK_INSTANCE_ASSET_EVENTS)
        .param("dag_id", dag_id)
        .param("dag_run_id", run_id)
        .param("task_id", task_id)
        .param("query", query)
}

/// `GET …/taskInstances/{task_id}/xcomEntries`.
#[get("/ui/api/task_instance/{dag_id}/{run_id}/{task_id}/xcom_entries?query")]
pub async fn task_instance_xcom_entries(
    dag_id: String,
    run_id: String,
    task_id: String,
    query: String,
) -> Result<TaskXComCollection, ServerFnError> {
    #[cfg(feature = "server")]
    {
        use crate::data::{auth, server_fns};

        let permissions =
            auth::require_dag_or_wildcard("GET", &dag_id, &[auth::Entity::Xcom]).await?;
        let readable = permissions.readable_dags();
        let body = airflow_api_core::ui::task_instance::xcom_entries(
            &dag_id,
            &run_id,
            &task_id,
            &query,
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

/// `GET …/xcomEntries/{xcom_key}`.
#[get("/ui/api/task_instance/{dag_id}/{run_id}/{task_id}/xcom_entry?key&map_index")]
pub async fn task_instance_xcom_entry(
    dag_id: String,
    run_id: String,
    task_id: String,
    key: String,
    map_index: i32,
) -> Result<TaskXComDetail, ServerFnError> {
    #[cfg(feature = "server")]
    {
        use crate::data::{auth, server_fns};

        auth::require_dag_or_wildcard("GET", &dag_id, &[auth::Entity::Xcom]).await?;
        let body = airflow_api_core::ui::task_instance::xcom_entry(
            &dag_id, &run_id, &task_id, &key, map_index,
        )
        .await
        .map_err(server_fns::api_error)?
        .ok_or_else(|| {
            auth::server_error(404, format!("XCom entry with key: `{key}` not found"))
        })?;
        serde_json::from_str(&body).map_err(|_| auth::server_error(500, "Internal Server Error"))
    }
    #[cfg(not(feature = "server"))]
    {
        unreachable!("the Dioxus macro replaces the body in the client build")
    }
}

/// `POST …/xcomEntries`.
#[post("/ui/api/task_instance/xcom/create")]
pub async fn create_task_instance_xcom(
    request: TaskXComCreate,
) -> Result<TaskXComDetail, ServerFnError> {
    #[cfg(feature = "server")]
    {
        use crate::data::{auth, server_fns};

        auth::require_same_origin()?;
        let permissions = auth::permissions().await?;
        if !airflow_fab::authorize::authorize_dag(
            &permissions,
            "POST",
            Some(&request.dag_id),
            airflow_fab::authorize::Entity::Xcom,
        ) {
            return Err(auth::server_error(403, "Forbidden"));
        }
        let body = serde_json::to_vec(&serde_json::json!({
            "key": request.key,
            "value": request.value,
            "map_index": request.map_index,
        }))
        .map_err(|_| auth::server_error(500, "Internal Server Error"))?;
        let body = airflow_api_core::ui::task_instance::xcom_create(
            &request.dag_id,
            &request.dag_run_id,
            &request.task_id,
            &body,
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

/// `PATCH …/xcomEntries/{xcom_key}`.
#[post("/ui/api/task_instance/xcom/update")]
pub async fn update_task_instance_xcom(
    request: TaskXComUpdate,
) -> Result<TaskXComDetail, ServerFnError> {
    #[cfg(feature = "server")]
    {
        use crate::data::{auth, server_fns};

        auth::require_same_origin()?;
        let permissions = auth::permissions().await?;
        if !airflow_fab::authorize::authorize_dag(
            &permissions,
            "PUT",
            Some(&request.dag_id),
            airflow_fab::authorize::Entity::Xcom,
        ) {
            return Err(auth::server_error(403, "Forbidden"));
        }
        let body = serde_json::to_vec(&serde_json::json!({
            "value": request.value,
            "map_index": request.map_index,
        }))
        .map_err(|_| auth::server_error(500, "Internal Server Error"))?;
        let body = airflow_api_core::ui::task_instance::xcom_update(
            &request.dag_id,
            &request.dag_run_id,
            &request.task_id,
            &request.key,
            &body,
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

/// `DELETE …/xcomEntries/{xcom_key}`.
#[post("/ui/api/task_instance/xcom/delete")]
pub async fn delete_task_instance_xcom(request: TaskXComDelete) -> Result<(), ServerFnError> {
    #[cfg(feature = "server")]
    {
        use crate::data::{auth, server_fns};

        auth::require_same_origin()?;
        let permissions = auth::permissions().await?;
        if !airflow_fab::authorize::authorize_dag(
            &permissions,
            "DELETE",
            Some(&request.dag_id),
            airflow_fab::authorize::Entity::Xcom,
        ) {
            return Err(auth::server_error(403, "Forbidden"));
        }
        airflow_api_core::ui::task_instance::xcom_delete(
            &request.dag_id,
            &request.dag_run_id,
            &request.task_id,
            &request.key,
            request.map_index,
        )
        .await
        .map_err(server_fns::api_error)
    }
    #[cfg(not(feature = "server"))]
    {
        unreachable!("the Dioxus macro replaces the body in the client build")
    }
}

/// `GET …/taskInstances/{task_id}/state-store`.
#[get("/ui/api/task_instance/{dag_id}/{run_id}/{task_id}/state_store?query")]
pub async fn task_instance_state_store(
    dag_id: String,
    run_id: String,
    task_id: String,
    query: String,
) -> Result<TaskStateStoreCollection, ServerFnError> {
    #[cfg(feature = "server")]
    {
        use crate::data::{auth, server_fns};

        auth::require_one_dag("GET", &dag_id, &[auth::Entity::TaskInstance]).await?;
        let body = airflow_api_core::ui::task_instance::task_state_store_list(
            &dag_id, &run_id, &task_id, &query,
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

/// `PUT …/state-store/{key}`.
#[post("/ui/api/task_instance/state_store/set")]
pub async fn set_task_instance_state_store(
    request: TaskStateStoreSet,
) -> Result<(), ServerFnError> {
    #[cfg(feature = "server")]
    {
        use crate::data::{auth, server_fns};

        auth::require_same_origin()?;
        let permissions = auth::permissions().await?;
        if !airflow_fab::authorize::authorize_dag(
            &permissions,
            "PUT",
            Some(&request.dag_id),
            airflow_fab::authorize::Entity::TaskInstance,
        ) {
            return Err(auth::server_error(403, "Forbidden"));
        }
        let body = serde_json::to_vec(&serde_json::json!({
            "value": request.value,
            "expires_at": request.expires_at.unwrap_or(Value::Null),
        }))
        .map_err(|_| auth::server_error(500, "Internal Server Error"))?;
        let query = format!("map_index={}", request.map_index);
        airflow_api_core::ui::task_instance::task_state_store_put(
            &request.dag_id,
            &request.dag_run_id,
            &request.task_id,
            &request.key,
            &query,
            &body,
        )
        .await
        .map_err(server_fns::api_error)
    }
    #[cfg(not(feature = "server"))]
    {
        unreachable!("the Dioxus macro replaces the body in the client build")
    }
}

/// `DELETE …/state-store/{key}`, or the clear-all variant without a key.
#[post("/ui/api/task_instance/state_store/delete")]
pub async fn delete_task_instance_state_store(
    request: TaskStateStoreDelete,
) -> Result<(), ServerFnError> {
    #[cfg(feature = "server")]
    {
        use crate::data::{auth, server_fns};

        auth::require_same_origin()?;
        let permissions = auth::permissions().await?;
        if !airflow_fab::authorize::authorize_dag(
            &permissions,
            "DELETE",
            Some(&request.dag_id),
            airflow_fab::authorize::Entity::TaskInstance,
        ) {
            return Err(auth::server_error(403, "Forbidden"));
        }
        let query = format!("map_index={}", request.map_index);
        match &request.key {
            Some(key) => airflow_api_core::ui::task_instance::task_state_store_delete(
                &request.dag_id,
                &request.dag_run_id,
                &request.task_id,
                key,
                &query,
            )
            .await
            .map_err(server_fns::api_error),
            None => airflow_api_core::ui::task_instance::task_state_store_clear(
                &request.dag_id,
                &request.dag_run_id,
                &request.task_id,
                &query,
            )
            .await
            .map_err(server_fns::api_error),
        }
    }
    #[cfg(not(feature = "server"))]
    {
        unreachable!("the Dioxus macro replaces the body in the client build")
    }
}

/// `GET …/{map_index}/hitlDetails/tries/{try_number}`; `query` carries the region coordinates.
#[get("/ui/api/task_instance/{dag_id}/{run_id}/{task_id}/hitl_try?map_index&try_number&query")]
pub async fn task_instance_hitl_try(
    dag_id: String,
    run_id: String,
    task_id: String,
    map_index: i32,
    try_number: i32,
    query: String,
) -> Result<TaskHitlTry, ServerFnError> {
    #[cfg(feature = "server")]
    {
        use crate::data::{auth, server_fns};

        auth::require_dag_or_wildcard(
            "GET",
            &dag_id,
            &[auth::Entity::HitlDetail, auth::Entity::TaskInstance],
        )
        .await?;
        let body = airflow_api_core::ui::task_instance::task_instance_hitl_try(
            &dag_id, &run_id, &task_id, map_index, try_number, &query,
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

/// `GET /api/v2/assets/events` narrowed to the task instance's produced events.
#[get("/ui/api/task_instance/{dag_id}/{run_id}/{task_id}/asset_events?query")]
pub async fn task_instance_asset_events(
    dag_id: String,
    run_id: String,
    task_id: String,
    query: String,
) -> Result<crate::data::server_fns::dag::AssetEventCollection, ServerFnError> {
    #[cfg(feature = "server")]
    {
        use crate::data::{auth, server_fns};

        auth::require("can_read", "Assets").await?;
        let _ = (&dag_id, &run_id, &task_id);
        let readable = auth::permissions().await?.readable_dags();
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
            "/ui/api/task_instance/{dag_id}/{run_id}/{task_id}/xcom_entries",
            "/ui/api/task_instance/{dag_id}/{run_id}/{task_id}/xcom_entry",
            "/ui/api/task_instance/{dag_id}/{run_id}/{task_id}/state_store",
            "/ui/api/task_instance/{dag_id}/{run_id}/{task_id}/hitl_try",
            "/ui/api/task_instance/{dag_id}/{run_id}/{task_id}/asset_events",
        ] {
            assert!(paths.contains(&path), "{path} is not registered");
        }
    }
}
