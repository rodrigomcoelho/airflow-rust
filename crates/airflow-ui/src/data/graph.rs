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

use airflow_ui_widgets::graph::{Direction, GraphStructure};

use crate::data::key::QueryKey;

/// Reads a graph's stored layout direction in the browser; outside it the default stands.
pub(crate) fn stored_direction(graph_id: &str) -> Direction {
    #[cfg(all(feature = "web", target_arch = "wasm32"))]
    {
        Direction::stored(&browser_storage(), graph_id)
    }
    #[cfg(not(all(feature = "web", target_arch = "wasm32")))]
    {
        let _ = graph_id;
        Direction::default()
    }
}

/// Persists a graph's layout direction (`direction-<graphId>`), like `DirectionDropdown`.
pub(crate) fn persist_direction(graph_id: &str, direction: Direction) {
    #[cfg(all(feature = "web", target_arch = "wasm32"))]
    {
        let mut storage = browser_storage();
        direction.persist(&mut storage, graph_id);
    }
    #[cfg(not(all(feature = "web", target_arch = "wasm32")))]
    {
        let _ = (graph_id, direction);
    }
}

#[cfg(all(feature = "web", target_arch = "wasm32"))]
fn browser_storage() -> impl airflow_ui_api::LocalStorage {
    struct BrowserStorage;

    impl airflow_ui_api::LocalStorage for BrowserStorage {
        fn get(&self, key: &str) -> Option<String> {
            web_sys::window()?
                .local_storage()
                .ok()
                .flatten()?
                .get_item(key)
                .ok()
                .flatten()
        }

        fn set(&mut self, key: &str, value: &str) {
            if let Some(storage) =
                web_sys::window().and_then(|window| window.local_storage().ok().flatten())
            {
                let _ = storage.set_item(key, value);
            }
        }

        fn remove(&mut self, key: &str) {
            if let Some(storage) =
                web_sys::window().and_then(|window| window.local_storage().ok().flatten())
            {
                let _ = storage.remove_item(key);
            }
        }
    }

    BrowserStorage
}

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

        auth::require_dag_or_wildcard(
            "GET",
            &dag_id,
            &[auth::Entity::None, auth::Entity::TaskInstance],
        )
        .await?;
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
