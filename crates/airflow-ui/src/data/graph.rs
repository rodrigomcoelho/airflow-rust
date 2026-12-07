//! `/ui/api/graph/*` server functions for the dependency graph.
//!
//! `GET /ui/structure/structure_data` is the 3.4.0 read the Graph view mounts
//! (`layouts/Details/Graph/Graph.tsx:73-84`). The body is built natively in
//! `airflow-api-core::ui::structure` (ADR-118) and deserialized into the shared
//! `airflow_ui_api::dto::structure` types the SVG renderer consumes.
//!
//! The query string is passed through verbatim: `airflow_api_core::ui::structure::StructureQuery`
//! owns the FastAPI contract (`root`, `include_upstream`, `include_downstream`, `depth`,
//! `version_number`, 422 shapes).
//!
//! Authorization matches the REST route: the global `DAGs` read for the Dag structure.

use dioxus::prelude::*;

use airflow_ui_widgets::graph::GraphStructure;

use crate::data::key::QueryKey;

/// Generated operation name, used for cache identity.
pub const STRUCTURE: &str = "StructureServiceStructureData";

/// Cache key of one structure read; the query string is the canonical filter identity.
pub fn structure_key(dag_id: &str, query: &str) -> QueryKey {
    QueryKey::new(STRUCTURE)
        .param("dag_id", dag_id)
        .param("query", query)
}

/// `GET /ui/structure/structure_data?dag_id=…`.
#[get("/ui/api/graph/structure/{dag_id}?query")]
pub async fn structure_data(
    dag_id: String,
    query: String,
) -> Result<GraphStructure, ServerFnError> {
    #[cfg(feature = "server")]
    {
        use crate::data::{auth, server_fns};

        auth::require("can_read", "DAGs").await?;
        let parsed = airflow_api_core::ui::structure::StructureQuery::parse(&query)
            .map_err(server_fns::api_error)?;
        let body = airflow_api_core::ui::structure::structure_data_native(&dag_id, &parsed)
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
    #[test]
    fn the_structure_read_is_a_registered_server_function() {
        assert!(
            dioxus::server::ServerFunction::collect()
                .iter()
                .any(
                    |function| function.path() == "/ui/api/graph/structure/{dag_id}"
                        && function.method() == dioxus::server::axum::http::Method::GET
                )
        );
    }
}
