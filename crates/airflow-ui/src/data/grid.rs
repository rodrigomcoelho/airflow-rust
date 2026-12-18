//! `/ui/api/grid/*` server functions for the run × task grid.
//!
//! Ports the two buffered grid reads of `airflow-core/src/airflow/api_fastapi/core_api/routes/ui/
//! grid.py:100-420` (Apache Airflow 3.4.0) through `airflow-api-core` (ADR-118). The third read,
//! `ti_summaries`, is NDJSON and stays a raw axum route in [`crate::server`] so the client can
//! render columns as each line arrives (MAP open question 7).
//!
//! The query string is passed through verbatim: `GridQuery` owns the exact FastAPI contract
//! (`limit` clamp, repeated `state`/`run_type`, 422 shapes), so the server function does not
//! re-declare 19 parameters that would drift from it.
//!
//! Both reads need the Dag's task instance and run reads, like the reference routes.

use dioxus::prelude::*;

use airflow_ui_api::dto::grid::{GridNode, GridRun};

/// `GET /ui/grid/runs/{dag_id}` (`GridService.getGridRuns`).
#[get("/ui/api/grid/runs/{dag_id}?query")]
pub async fn grid_runs(dag_id: String, query: String) -> Result<Vec<GridRun>, ServerFnError> {
    crate::data::auth::require_dag_or_wildcard(
        "GET",
        &dag_id,
        &[
            crate::data::auth::Entity::TaskInstance,
            crate::data::auth::Entity::Run,
        ],
    )
    .await?;
    let parsed = airflow_api_core::ui::grid::GridQuery::parse(&query).map_err(api_error)?;
    let body = airflow_api_core::ui::grid::grid_runs_native(&dag_id, &parsed)
        .await
        .map_err(api_error)?;
    serde_json::from_str(&body).map_err(|error| internal_error(error.to_string()))
}

/// `GET /ui/grid/structure/{dag_id}` (`GridService.getDagStructure`).
#[get("/ui/api/grid/structure/{dag_id}?query")]
pub async fn grid_structure(dag_id: String, query: String) -> Result<Vec<GridNode>, ServerFnError> {
    crate::data::auth::require_dag_or_wildcard(
        "GET",
        &dag_id,
        &[
            crate::data::auth::Entity::TaskInstance,
            crate::data::auth::Entity::Run,
        ],
    )
    .await?;
    let parsed = airflow_api_core::ui::grid::GridQuery::parse(&query).map_err(api_error)?;
    let body = airflow_api_core::ui::grid::grid_structure_native(&dag_id, &parsed)
        .await
        .map_err(api_error)?;
    serde_json::from_str(&body).map_err(|error| internal_error(error.to_string()))
}

#[cfg(feature = "server")]
use crate::data::server_fns::{api_error, internal_error};

#[cfg(all(test, feature = "server"))]
mod tests {
    #[test]
    fn both_reads_are_registered_server_functions() {
        // The macro path is the dispatch contract (`is_server_fn`); a typo here would make the
        // front door answer the SPA shell instead of the data.
        assert!(
            dioxus::server::ServerFunction::collect()
                .iter()
                .any(|function| function.path() == "/ui/api/grid/runs/{dag_id}"
                    && function.method() == dioxus::server::axum::http::Method::GET)
        );
        assert!(
            dioxus::server::ServerFunction::collect()
                .iter()
                .any(
                    |function| function.path() == "/ui/api/grid/structure/{dag_id}"
                        && function.method() == dioxus::server::axum::http::Method::GET
                )
        );
    }
}
