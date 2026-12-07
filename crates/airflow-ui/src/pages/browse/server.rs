//! `/ui/api/deadlines` and `/ui/api/events` server functions (RT-29).
//!
//! Auth matches the routes the UI calls: `Audit Logs` for the event-log read
//! (`routes/public/event_logs.py`, mapped in `units/permissions.rs`) and `DAGs` read for deadlines
//! (`requires_access_dag(method="GET", access_entity=RUN)` in `routes/ui/deadlines.py`). Both reads
//! are native: events reuse `airflow-ops` through `airflow-api-core::events`, deadlines run the new
//! query in `airflow-api-core::deadlines`.

#[cfg(feature = "server")]
use dioxus::prelude::ServerFnError;
use dioxus::prelude::*;

use airflow_ui_api::dto::browse::{DeadlineCollection, EventLogCollection};

/// `GET /api/v2/eventLogs` with filters, ordering and pagination.
#[get("/ui/api/events?query")]
pub async fn event_logs(query: Option<String>) -> Result<EventLogCollection, ServerFnError> {
    #[cfg(feature = "server")]
    {
        use crate::data::auth;

        auth::require("can_read", "Audit Logs").await?;
        airflow_api_core::events::event_logs(query.as_deref().unwrap_or_default())
            .await
            .map_err(crate::data::server_fns::api_error)
    }
    #[cfg(not(feature = "server"))]
    {
        unreachable!("the Dioxus macro replaces the body in the client build")
    }
}

/// `GET /ui/dags/{dag_id}/dagRuns/{dag_run_id}/deadlines` with filters, ordering and pagination.
#[get("/ui/api/deadlines?query")]
pub async fn deadlines(query: Option<String>) -> Result<DeadlineCollection, ServerFnError> {
    #[cfg(feature = "server")]
    {
        use crate::data::auth;

        auth::require("can_read", "DAGs").await?;
        airflow_api_core::deadlines::deadlines(query.as_deref().unwrap_or_default())
            .await
            .map_err(crate::data::server_fns::api_error)
    }
    #[cfg(not(feature = "server"))]
    {
        unreachable!("the Dioxus macro replaces the body in the client build")
    }
}

#[cfg(all(test, feature = "server"))]
mod tests {
    use super::*;

    async fn unauthorized(
        future: impl std::future::Future<Output = Result<impl std::fmt::Debug, ServerFnError>>,
    ) -> ServerFnError {
        match future.await {
            Err(error) => error,
            Ok(value) => panic!("expected a 401, got {value:?}"),
        }
    }

    #[tokio::test]
    async fn every_read_requires_authentication_before_any_work() {
        for future in [
            unauthorized(event_logs(None)).await,
            unauthorized(deadlines(None)).await,
        ] {
            match future {
                ServerFnError::ServerError { code, .. } => assert_eq!(code, 401),
                other => panic!("expected a 401, got {other:?}"),
            }
        }
    }

    #[test]
    fn server_functions_are_registered() {
        let functions = dioxus::server::ServerFunction::collect();
        for path in ["/ui/api/events", "/ui/api/deadlines"] {
            assert!(
                functions.iter().any(|function| function.path() == path),
                "{path} is not registered"
            );
        }
    }

    #[test]
    fn the_router_matches_them_segment_wise() {
        for path in ["/ui/api/events", "/ui/api/deadlines"] {
            assert!(crate::server::is_server_fn(
                &dioxus::server::axum::http::Method::GET,
                path
            ));
        }
    }
}
