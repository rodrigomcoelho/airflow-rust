//! `/ui/api/xcoms`: the global XCom list BFF (RT-30).
//!
//! `GET /api/v2/dags/~/dagRuns/~/taskInstances/~/xcomEntries` is native in
//! `airflow-api-core::ui::xcoms`; the task-instance shape of the same route stays in
//! `ui::task_instance::xcom_entries`. Auth mirrors the REST route: the `XComs` read and any Dag
//! read, then the query is scoped to the caller's readable Dag ids like
//! `ReadableXcomFilter`.

#[cfg(feature = "server")]
use dioxus::prelude::ServerFnError;
use dioxus::prelude::*;

use crate::data::server_fns::task_instance::TaskXComCollection;

/// `GET /api/v2/dags/~/dagRuns/~/taskInstances/~/xcomEntries` with the page's filters.
#[get("/ui/api/xcoms?query")]
pub(crate) async fn xcoms(query: Option<String>) -> Result<TaskXComCollection, ServerFnError> {
    #[cfg(feature = "server")]
    {
        use crate::data::{auth, server_fns};

        let permissions = auth::require_dag_access("GET", None, &[airflow_fab::authorize::Entity::Xcom]).await?;
        let readable = permissions.readable_dags();
        let body =
            airflow_api_core::ui::xcoms::entries(query.as_deref().unwrap_or_default(), readable.as_ref())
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
    use super::*;
    use crate::data::server_fns::common::test_support::unauthorized;

    #[tokio::test]
    async fn the_global_read_requires_authentication_before_any_work() {
        match unauthorized(xcoms(None)).await {
            ServerFnError::ServerError { code, .. } => assert_eq!(code, 401),
            other => panic!("expected a 401, got {other:?}"),
        }
    }
}
