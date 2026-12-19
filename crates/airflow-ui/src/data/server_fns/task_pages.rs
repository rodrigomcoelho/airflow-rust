//! `/ui/api/task_pages/*` server functions (RT-20/RT-21), calling `airflow-api-core` in process.
//!
//! Only the Dag-scoped HITL collection lives here: the task page reads it to decide whether its
//! Required Actions tab exists and how many answers wait (`useRequiredActionTabs.ts`). The other
//! reads of the two pages are the existing `data::detail` (Dag, task, summaries) and
//! `data::server_fns::dag` (task-instance list) surfaces.

#[cfg(feature = "server")]
use dioxus::prelude::ServerFnError;
use dioxus::prelude::*;

use airflow_ui_api::dto::hitl::HitlDetailCollection;
use airflow_ui_api::dto::runs::TaskInstanceCollection;
use serde::{Deserialize, Serialize};

use crate::data::key::QueryKey;

/// The two counts the tab strip needs from `useRequiredActionTabs.ts`.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct TaskHitl {
    pub total_entries: i64,
    pub pending_actions: i64,
}

pub const TASK_HITL: &str = "TaskInstanceServiceGetHitlDetails";
pub const TASK_INSTANCES: &str = "TaskInstanceServiceGetTaskInstances";

pub fn task_instances_key(dag_id: &str, run_id: &str, query: &str) -> QueryKey {
    QueryKey::new(TASK_INSTANCES)
        .param("dag_id", dag_id)
        .param("dag_run_id", run_id)
        .param("query", query)
}

/// `GET /api/v2/dags/{dag_id}/dagRuns/{dag_run_id}/taskInstances` for a detail page's table.
#[get("/ui/api/task_pages/task_instances/{dag_id}/{run_id}?query")]
pub async fn task_instances(
    dag_id: String,
    run_id: String,
    query: String,
) -> Result<TaskInstanceCollection, ServerFnError> {
    #[cfg(feature = "server")]
    {
        use crate::data::auth;

        auth::require_one_dag("GET", &dag_id, &[auth::Entity::TaskInstance]).await?;
        let body = airflow_api_core::ui::task_pages::task_instances(&dag_id, &run_id, &query)
            .await
            .map_err(crate::data::server_fns::api_error)?;
        serde_json::from_str(&body).map_err(|_| auth::server_error(500, "Internal Server Error"))
    }
    #[cfg(not(feature = "server"))]
    {
        unreachable!("the Dioxus macro replaces the body in the client build")
    }
}

pub fn task_hitl_key(dag_id: &str, query: &str) -> QueryKey {
    QueryKey::new(TASK_HITL)
        .param("dag_id", dag_id)
        .param("query", query)
}

/// `GET /api/v2/dags/{dag_id}/dagRuns/~/hitlDetails?task_id=…` for the tab strip.
#[get("/ui/api/task_pages/hitl/{dag_id}?query")]
pub async fn task_hitl(
    dag_id: String,
    query: Option<String>,
) -> Result<HitlDetailCollection, ServerFnError> {
    #[cfg(feature = "server")]
    {
        use crate::data::auth;

        let permissions = auth::require_dag_or_wildcard(
            "GET",
            &dag_id,
            &[auth::Entity::HitlDetail, auth::Entity::TaskInstance],
        )
        .await?;
        let readable = permissions.readable_dags();
        let body = airflow_api_core::ui::task_pages::task_hitl(
            &dag_id,
            query.as_deref().unwrap_or_default(),
            readable.as_ref(),
        )
        .await
        .map_err(crate::data::server_fns::api_error)?;
        serde_json::from_str(&body).map_err(|_| auth::server_error(500, "Internal Server Error"))
    }
    #[cfg(not(feature = "server"))]
    {
        unreachable!("the Dioxus macro replaces the body in the client build")
    }
}
