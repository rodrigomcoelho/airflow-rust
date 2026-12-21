//! The plugin catalog: `GET /api/v2/plugins` through the data layer.
//!
//! The React UI calls `usePluginServiceGetPlugins()` once per page and flattens the result for
//! nav items, tabs, actions and inline slots (`queries/usePlugins.tsx`). This module provides the
//! same operation as a `/ui/api/plugins` server function plus a client-only query hook, so the
//! list is fetched once after hydration and shared by every slot through
//! [`PluginCatalogProvider`].
//!
//! The server side is the same native path as `/api/v2/plugins`: the plugin list is Python-defined
//! (`plugins_manager.get_plugin_info()`), so `airflow-dags` asks the metadata child and relays the
//! `PluginCollectionResponse` body (`crates/airflow-dags/src/metadata.rs`, ADR-100). The React UI
//! requests the list without pagination and silently loses entries past the 50-entry fallback
//! limit; this port keeps that behavior for parity (research `ui-plugins-and-ui-switch.md`
//! §1.1, trap 23) instead of asking for `limit=100`.
//!
//! Auth: `/api/v2/plugins` requires the FAB `Plugins` view; a Viewer gets 403 and the React UI
//! renders no plugin entries. The server function enforces the same `can_read`/`Plugins` pair.

#[cfg(feature = "server")]
use dioxus::prelude::ServerFnError;
use dioxus::prelude::*;

use crate::data::client::QueryResult;
use crate::data::error::QueryError;
use crate::data::hooks::{QueryOptions, use_query};
use crate::data::key::QueryKey;
use crate::plugins::types::{PluginCollection, PluginResponse};

/// The generated operation name (`usePluginServiceGetPluginsKey`, `queries/common.ts`).
pub const PLUGIN_LIST: &str = "PluginServiceGetPlugins";

/// `true` only in the wasm build. The React UI fetches plugins after mount; SSR renders no plugin
/// content, which is also what makes hydration safe (ADR-110).
const CLIENT: bool = cfg!(all(feature = "web", target_arch = "wasm32"));

/// The query key for the unpaginated list, matching `usePluginServiceGetPluginsKey`.
pub fn plugin_list_key() -> QueryKey {
    QueryKey::new(PLUGIN_LIST)
}

/// `GET /api/v2/plugins` for the UI.
///
/// No `limit`/`offset`: the React host makes the same request and ignores `total_entries`.
#[get("/ui/api/plugins")]
pub async fn plugins() -> Result<PluginCollection, ServerFnError> {
    #[cfg(feature = "server")]
    {
        use crate::data::auth;

        let claims = auth::require("can_read", "Plugins").await?;
        if !airflow_dags::metadata_native() {
            return Err(auth::server_error(
                503,
                "The plugin metadata child is not configured",
            ));
        }
        let teams = auth::plugin_teams(&claims).await?;
        let body = airflow_dags::fetch_plugins_metadata(None, None, teams.as_deref())
            .await
            .map_err(|error| auth::server_error(502, error))?;
        serde_json::from_str(&body).map_err(|_| auth::server_error(502, "Invalid plugin metadata"))
    }
    #[cfg(not(feature = "server"))]
    {
        unreachable!("the Dioxus macro replaces the body in the client build")
    }
}

/// `usePluginServiceGetPlugins()` for a page that needs the catalog during SSR.
///
/// It fetches on the server, so a page that renders plugin tabs in its first paint can do so; the
/// shell uses [`use_client_plugins`] instead, because upstream never blocks a page on the list.
pub fn use_plugins() -> Result<QueryResult<PluginCollection>, RenderError> {
    use_query(
        plugin_list_key(),
        || async { plugins().await.map_err(QueryError::from_server_fn) },
        QueryOptions::default(),
    )
}

/// The same query, client-only. This is the upstream timing: the first paint has no plugin
/// contributions, and they appear after the list arrives.
pub fn use_client_plugins() -> Result<QueryResult<PluginCollection>, RenderError> {
    use_query(
        plugin_list_key(),
        || async { plugins().await.map_err(QueryError::from_server_fn) },
        QueryOptions::<PluginCollection> {
            enabled: CLIENT,
            ..QueryOptions::default()
        },
    )
}

/// The catalog every slot reads, provided once above the router.
#[derive(Clone, Copy)]
pub struct PluginCatalog(pub Signal<Vec<PluginResponse>>);

impl PluginCatalog {
    pub fn plugins(&self) -> Vec<PluginResponse> {
        self.0.read().clone()
    }

    pub fn is_empty(&self) -> bool {
        self.0.read().is_empty()
    }
}

/// Fetches the plugin list after hydration and shares it with the slot tree.
///
/// The app root wraps the router in this provider. SSR renders an empty catalog — the same tree
/// the first client render produces — and the island mounts only after the query resolves.
#[component]
pub fn PluginCatalogProvider(children: Element) -> Element {
    let mut catalog = use_signal(Vec::<PluginResponse>::new);
    let query = use_client_plugins().ok();
    let data = query.and_then(|result| result.data);
    use_effect(use_reactive((&data,), move |(data,)| {
        if let Some(collection) = data {
            catalog.set(collection.plugins);
        }
    }));
    use_context_provider(|| PluginCatalog(catalog));
    rsx! { {children} }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_key_uses_the_generated_operation_name() {
        assert_eq!(plugin_list_key().endpoint(), PLUGIN_LIST);
        assert!(plugin_list_key().param_pairs().is_empty());
    }

    #[test]
    fn the_fixture_collection_decodes() {
        let collection: PluginCollection =
            serde_json::from_str(r#"{"plugins":[{"name":"a"}],"total_entries":1}"#)
                .expect("decode");
        assert_eq!(collection.plugins.len(), 1);
    }
}
