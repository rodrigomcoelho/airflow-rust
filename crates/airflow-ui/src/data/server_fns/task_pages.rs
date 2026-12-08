//! `/ui/api/task_pages/*` server functions (RT-21), calling `airflow-api-core` in process.
//!
//! Only the Dag-scoped HITL collection lives here: the task page reads it to decide whether its
//! Required Actions tab exists and how many answers wait (`useRequiredActionTabs.ts`). The other
//! reads of the page are the existing `data::detail` (Dag, task, summaries) and
//! `data::server_fns::dag` (task-instance list) surfaces.

#[cfg(feature = "server")]
use dioxus::prelude::ServerFnError;
use dioxus::prelude::*;

use airflow_ui_api::dto::hitl::HitlDetailCollection;
use serde::{Deserialize, Serialize};

use crate::data::key::QueryKey;

/// The two counts the tab strip needs from `useRequiredActionTabs.ts`.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct TaskHitl {
    pub total_entries: i64,
    pub pending_actions: i64,
}

pub const TASK_HITL: &str = "TaskInstanceServiceGetHitlDetails";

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

        auth::require("can_read", "DAGs").await?;
        auth::require("can_read", "HITL Detail").await?;
        let body = airflow_api_core::ui::task_pages::task_hitl(
            &dag_id,
            query.as_deref().unwrap_or_default(),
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
