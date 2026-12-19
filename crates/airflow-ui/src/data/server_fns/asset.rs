//! `/ui/api/assets*` reads and writes of the asset detail page (RT-23).
//!
//! Sources (Apache Airflow 3.4.0):
//! - `pages/Asset/AssetLayout.tsx` reads `GET /api/v2/assets/{asset_id}`;
//! - `pages/Asset/AssetEvents.tsx` reads `GET /api/v2/assets/events?asset_id=…`;
//! - `pages/Asset/AssetStateStore/AssetStateStore.tsx` reads
//!   `GET /api/v2/assets/{asset_id}/state-store` and its modal writes the `PUT`/`DELETE` variants;
//! - `pages/Asset/AssetGraph.tsx` reads `GET /ui/dependencies?node_id=asset:<id>`.
//!
//! Every call resolves the caller from the request cookie/Bearer and enforces the same FAB
//! permission as the REST route; mutations also run the same-origin check. The state store BFF
//! carries the path parameters as query keys because a server function cannot own the REST path.
//!
//! Stand-ins: the tab reads `limit`/`offset` only, as the reference list does; it has no sort menu
//! (the upstream table leaves every column unsorted).

use dioxus::prelude::*;
use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::data::key::QueryKey;

/// Generated operation names, used for cache identity and invalidation.
pub const ASSET_DETAIL: &str = "AssetServiceGetAsset";
pub const ASSET_DETAIL_EVENTS: &str = "AssetServiceGetAssetEvents";
pub const ASSET_PARTITIONS: &str = "AssetServiceGetAssetPartitions";
pub const ASSET_STATE_STORE: &str = "AssetStateStoreServiceListAssetStateStore";
pub const ASSET_DEPENDENCIES: &str = "DependenciesServiceGetDependencies";

/// `useAssetServiceGetAssetKey`.
pub fn asset_key(asset_id: &str) -> QueryKey {
    QueryKey::new(ASSET_DETAIL).param("asset_id", asset_id)
}

/// `useAssetServiceGetAssetEventsKey` with the tab's query.
pub fn asset_events_key(asset_id: &str, query: &str) -> QueryKey {
    QueryKey::new(ASSET_DETAIL_EVENTS)
        .param("asset_id", asset_id)
        .param("query", query)
}

/// `useAssetServiceGetAssetPartitionsKey` with the tab's query.
pub fn asset_partitions_key(asset_id: &str, query: &str) -> QueryKey {
    QueryKey::new(ASSET_PARTITIONS)
        .param("asset_id", asset_id)
        .param("query", query)
}

/// `useAssetStateStoreServiceListAssetStateStoreKey` with the tab's page.
pub fn state_store_key(asset_id: &str, query: &str) -> QueryKey {
    QueryKey::new(ASSET_STATE_STORE)
        .param("asset_id", asset_id)
        .param("query", query)
}

/// `useDependenciesServiceGetDependenciesKey`.
pub fn dependencies_key(node_id: &str, dependency_type: &str) -> QueryKey {
    QueryKey::new(ASSET_DEPENDENCIES)
        .param("node_id", node_id)
        .param("dependency_type", dependency_type)
}

/// `AssetStateStoreLastUpdatedBy` (`datamodels/asset_state_store.py:22-36`).
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct AssetStateStoreWriter {
    pub kind: String,
    #[serde(default)]
    pub dag_id: Option<String>,
    #[serde(default)]
    pub run_id: Option<String>,
    #[serde(default)]
    pub task_id: Option<String>,
    #[serde(default)]
    pub map_index: Option<i32>,
    #[serde(default)]
    pub task_instance_id: Option<String>,
    #[serde(default)]
    pub region_id: Option<String>,
    #[serde(default)]
    pub region_index: Option<i32>,
    #[serde(default)]
    pub try_number: Option<i32>,
}

/// `AssetStateStoreResponse` (`datamodels/asset_state_store.py:39-45`).
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct AssetStateStoreEntry {
    pub key: String,
    pub value: Value,
    pub updated_at: String,
    #[serde(default)]
    pub last_updated_by: Option<AssetStateStoreWriter>,
}

/// `AssetStateStoreCollectionResponse` (`datamodels/asset_state_store.py:48-52`).
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct AssetStateStoreCollection {
    pub asset_state_store: Vec<AssetStateStoreEntry>,
    pub total_entries: i64,
}

/// `AssetStateStoreBody` (`datamodels/asset_state_store.py:55-57`): a strict `value`.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct AssetStateStoreBody {
    pub value: Value,
}

/// `GET /api/v2/assets/{asset_id}` (`routes/public/assets.py:610-616`).
#[get("/ui/api/assets/detail?asset_id")]
pub async fn asset(
    asset_id: i32,
) -> Result<airflow_ui_api::dto::assets::AssetResponse, ServerFnError> {
    #[cfg(feature = "server")]
    {
        use crate::data::{auth, server_fns};

        // `get_asset` embeds the aliases, so it requires both resources.
        auth::require("can_read", "Assets").await?;
        auth::require("can_read", "Asset Aliases").await?;
        let readable = auth::permissions().await?.readable_dags();
        airflow_api_core::ui::assets::asset(asset_id, readable.as_ref())
            .await
            .map_err(server_fns::api_error)
    }
    #[cfg(not(feature = "server"))]
    {
        unreachable!("the Dioxus macro replaces the body in the client build")
    }
}

/// `GET /api/v2/assets/events?asset_id=…` (`routes/public/assets.py:294-388`).
#[get("/ui/api/assets/asset-events?query")]
pub async fn asset_events(
    query: String,
) -> Result<crate::data::server_fns::dag::AssetEventCollection, ServerFnError> {
    #[cfg(feature = "server")]
    {
        use crate::data::{auth, server_fns};

        auth::require("can_read", "Assets").await?;
        let readable = auth::permissions().await?.readable_dags();
        let body = airflow_api_core::ui::assets::asset_events(&query, readable.as_ref())
            .await
            .map_err(server_fns::api_error)?;
        serde_json::from_str(&body).map_err(|_| auth::server_error(500, "Internal Server Error"))
    }
    #[cfg(not(feature = "server"))]
    {
        unreachable!("the Dioxus macro replaces the body in the client build")
    }
}

/// `GET /ui/assets/{asset_id}/partitions`: the BFF query carries `asset_id` and the filters.
#[get("/ui/api/assets/partitions?query")]
pub async fn asset_partitions(
    query: String,
) -> Result<airflow_ui_api::dto::assets::AssetPartitionCollection, ServerFnError> {
    #[cfg(feature = "server")]
    {
        use crate::data::{auth, server_fns};

        auth::require("can_read", "Assets").await?;
        let readable = auth::permissions().await?.readable_dags();
        airflow_api_core::ui::assets::asset_partitions(&query, readable.as_ref())
            .await
            .map_err(server_fns::api_error)
    }
    #[cfg(not(feature = "server"))]
    {
        unreachable!("the Dioxus macro replaces the body in the client build")
    }
}

/// `GET /ui/dependencies` (`routes/ui/dependencies.py:28-73`).
///
/// The REST route answers 404 when the requested node has no connected component (an asset
/// without a scheduling graph). Under Simple multi-team that 404 reaches the caller, matching
/// the reference status; the page filters it and renders the empty canvas. Other deployments
/// keep the BFF's "success is 200" contract by answering the empty graph.
#[get("/ui/api/assets/dependencies?query")]
pub async fn dependencies(
    query: String,
) -> Result<airflow_ui_api::dto::dependencies::DependencyGraph, ServerFnError> {
    #[cfg(feature = "server")]
    {
        use crate::data::{auth, server_fns};

        // `requires_access_dag("GET", DagAccessEntity.DEPENDENCIES)`.
        let readable =
            auth::require_dag_access("GET", None, &[airflow_fab::authorize::Entity::Dependencies])
                .await?
                .readable_dags();
        let query = airflow_api_core::ui::dependencies::DependenciesQuery::parse(&query)
            .map_err(server_fns::api_error)?;
        match airflow_api_core::ui::dependencies::dependencies(&query, readable.as_ref()).await {
            Ok(graph) => Ok(graph),
            Err(error @ airflow_api_core::ApiError::Response { status: 404, .. })
                if query.dependency_type
                    == airflow_api_core::ui::dependencies::DependencyType::Scheduling =>
            {
                if auth::multi_team_simple() {
                    Err(server_fns::api_error(error))
                } else {
                    Ok(airflow_ui_api::dto::dependencies::DependencyGraph::default())
                }
            }
            Err(error) => Err(server_fns::api_error(error)),
        }
    }
    #[cfg(not(feature = "server"))]
    {
        unreachable!("the Dioxus macro replaces the body in the client build")
    }
}

/// `GET /api/v2/assets/{asset_id}/state-store`.
#[get("/ui/api/assets/state-store?query")]
pub async fn asset_state_store(query: String) -> Result<AssetStateStoreCollection, ServerFnError> {
    #[cfg(feature = "server")]
    {
        use crate::data::{auth, server_fns};

        auth::require("can_read", "Assets").await?;
        let readable = auth::permissions().await?.readable_dags();
        let body = airflow_api_core::ui::assets::asset_state_store(&query, readable.as_ref())
            .await
            .map_err(server_fns::api_error)?;
        serde_json::from_str(&body).map_err(|_| auth::server_error(500, "Internal Server Error"))
    }
    #[cfg(not(feature = "server"))]
    {
        unreachable!("the Dioxus macro replaces the body in the client build")
    }
}

/// `PUT /api/v2/assets/{asset_id}/state-store/{key}`.
#[put("/ui/api/assets/state-store?asset_id&key")]
pub async fn set_asset_state_store(
    asset_id: String,
    key: String,
    body: AssetStateStoreBody,
) -> Result<(), ServerFnError> {
    #[cfg(feature = "server")]
    {
        use crate::data::{auth, server_fns};

        auth::require_same_origin()?;
        auth::require("can_edit", "Assets").await?;
        let query = form_urlencoded::Serializer::new(String::new())
            .append_pair("asset_id", &asset_id)
            .append_pair("key", &key)
            .finish();
        let bytes = serde_json::to_vec(&body)
            .map_err(|_| server_fns::internal_error("body".to_string()))?;
        airflow_api_core::ui::assets::set_asset_state_store(&query, &bytes)
            .await
            .map_err(server_fns::api_error)
    }
    #[cfg(not(feature = "server"))]
    {
        unreachable!("the Dioxus macro replaces the body in the client build")
    }
}

/// `DELETE /api/v2/assets/{asset_id}/state-store/{key}`, and the clear-all variant without a key.
#[delete("/ui/api/assets/state-store?asset_id&key")]
pub async fn delete_asset_state_store(
    asset_id: String,
    key: Option<String>,
) -> Result<(), ServerFnError> {
    #[cfg(feature = "server")]
    {
        use crate::data::{auth, server_fns};

        auth::require_same_origin()?;
        auth::require("can_delete", "Assets").await?;
        let mut serializer = form_urlencoded::Serializer::new(String::new());
        serializer.append_pair("asset_id", &asset_id);
        let result = match key {
            Some(key) => {
                serializer.append_pair("key", &key);
                let query = serializer.finish();
                airflow_api_core::ui::assets::delete_asset_state_store(&query).await
            }
            None => {
                let query = serializer.finish();
                airflow_api_core::ui::assets::clear_asset_state_store(&query).await
            }
        };
        result.map_err(server_fns::api_error)
    }
    #[cfg(not(feature = "server"))]
    {
        unreachable!("the Dioxus macro replaces the body in the client build")
    }
}

#[cfg(all(test, feature = "server"))]
mod tests {
    use super::*;
    use dioxus::server::ServerFunction;

    #[test]
    fn every_asset_detail_read_is_registered() {
        let paths: Vec<&str> = ServerFunction::collect()
            .iter()
            .map(|function| function.path())
            .collect();
        for path in [
            "/ui/api/assets/detail",
            "/ui/api/assets/asset-events",
            "/ui/api/assets/partitions",
            "/ui/api/assets/dependencies",
            "/ui/api/assets/state-store",
        ] {
            assert!(paths.contains(&path), "{path} is not registered");
        }
    }

    #[test]
    fn the_state_store_body_is_strict() {
        assert!(serde_json::from_str::<AssetStateStoreBody>(r#"{"value":{"a":1}}"#).is_ok());
        assert!(serde_json::from_str::<AssetStateStoreBody>(r#"{"value":1,"extra":2}"#).is_err());
    }
}
