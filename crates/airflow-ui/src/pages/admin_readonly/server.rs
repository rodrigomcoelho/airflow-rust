//! `/ui/api/admin/*` server functions for the read-only admin pages (RT-27).
//!
//! Auth matches the REST routes: `Configurations`, `Plugins`, `Providers` and `Jobs` reads
//! (`core_api/routes/public/{config,plugins,providers,job}.py`). Plugins, providers and the
//! config option values are Python-defined, so those reads use the same metadata child as
//! `/api/v2/{plugins,providers}` (`crates/airflow-dags/src/metadata.rs`, ADR-100); config falls
//! back to the native `airflow-config` inventory when the child is not configured. The jobs read
//! is native SQL (`airflow_api_core::jobs`).

#[cfg(feature = "server")]
use dioxus::prelude::ServerFnError;
use dioxus::prelude::*;

use airflow_ui_api::dto::admin::{
    Config, JobCollection, PluginImportErrorCollection, ProviderCollection,
};

use crate::plugins::types::PluginCollection;

#[cfg(feature = "server")]
use super::query::parse_page;

/// `_check_expose_config`'s 403 detail.
#[cfg(feature = "server")]
const NOT_EXPOSED: &str = "Your Airflow administrator chose not to expose the configuration, most likely for security reasons.";

/// `GET /api/v2/config`, gated by `[api] expose_config`.
#[get("/ui/api/admin/configs")]
pub async fn config_sections() -> Result<Config, ServerFnError> {
    #[cfg(feature = "server")]
    {
        use crate::data::auth;

        auth::require("can_read", "Configurations").await?;
        if !airflow_api_core::config::expose_config() {
            return Err(auth::server_error(403, NOT_EXPOSED));
        }
        if airflow_dags::metadata_native() {
            let body = airflow_dags::fetch_metadata("config", None, None)
                .await
                .map_err(|error| auth::server_error(502, error))?;
            return serde_json::from_str(&body)
                .map_err(|_| auth::server_error(502, "Invalid config metadata"));
        }
        Ok(airflow_api_core::config::config())
    }
    #[cfg(not(feature = "server"))]
    {
        unreachable!("the Dioxus macro replaces the body in the client build")
    }
}

/// `GET /api/v2/plugins` with the page's pagination.
#[get("/ui/api/admin/plugins?query")]
pub async fn plugin_list(query: Option<String>) -> Result<PluginCollection, ServerFnError> {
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
        let (limit, offset) = parse_page(query.as_deref().unwrap_or_default())
            .map_err(|error| auth::server_error(422, error))?;
        let teams = auth::plugin_teams(&claims).await?;
        let body = airflow_dags::fetch_plugins_metadata(limit, offset, teams.as_deref())
            .await
            .map_err(|error| auth::server_error(502, error))?;
        serde_json::from_str(&body).map_err(|_| auth::server_error(502, "Invalid plugin metadata"))
    }
    #[cfg(not(feature = "server"))]
    {
        unreachable!("the Dioxus macro replaces the body in the client build")
    }
}

/// `GET /api/v2/plugins/importErrors`.
#[get("/ui/api/admin/plugin-import-errors")]
pub async fn plugin_import_errors() -> Result<PluginImportErrorCollection, ServerFnError> {
    #[cfg(feature = "server")]
    {
        use crate::data::auth;

        auth::require("can_read", "Plugins").await?;
        if !airflow_dags::metadata_native() {
            return Err(auth::server_error(
                503,
                "The plugin metadata child is not configured",
            ));
        }
        let body = airflow_dags::fetch_metadata("plugin_import_errors", None, None)
            .await
            .map_err(|error| auth::server_error(502, error))?;
        serde_json::from_str(&body)
            .map_err(|_| auth::server_error(502, "Invalid plugin import error metadata"))
    }
    #[cfg(not(feature = "server"))]
    {
        unreachable!("the Dioxus macro replaces the body in the client build")
    }
}

/// `GET /api/v2/providers` with the page's pagination.
#[get("/ui/api/admin/providers?query")]
pub async fn provider_list(query: Option<String>) -> Result<ProviderCollection, ServerFnError> {
    #[cfg(feature = "server")]
    {
        use crate::data::auth;

        auth::require("can_read", "Providers").await?;
        if !airflow_dags::metadata_native() {
            return Err(auth::server_error(
                503,
                "The provider metadata child is not configured",
            ));
        }
        let (limit, offset) = parse_page(query.as_deref().unwrap_or_default())
            .map_err(|error| auth::server_error(422, error))?;
        let body = airflow_dags::fetch_metadata("providers", limit, offset)
            .await
            .map_err(|error| auth::server_error(502, error))?;
        serde_json::from_str(&body)
            .map_err(|_| auth::server_error(502, "Invalid provider metadata"))
    }
    #[cfg(not(feature = "server"))]
    {
        unreachable!("the Dioxus macro replaces the body in the client build")
    }
}

/// `GET /api/v2/jobs` with filters, ordering and pagination.
#[get("/ui/api/admin/jobs?query")]
pub async fn jobs_page(query: Option<String>) -> Result<JobCollection, ServerFnError> {
    #[cfg(feature = "server")]
    {
        use crate::data::auth;

        auth::require("can_read", "Jobs").await?;
        let readable = auth::permissions().await?.readable_dags();
        airflow_api_core::jobs::jobs(query.as_deref().unwrap_or_default(), readable.as_ref())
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
            unauthorized(config_sections()).await,
            unauthorized(plugin_list(None)).await,
            unauthorized(plugin_import_errors()).await,
            unauthorized(provider_list(None)).await,
            unauthorized(jobs_page(None)).await,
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
        for path in [
            "/ui/api/admin/configs",
            "/ui/api/admin/plugins",
            "/ui/api/admin/plugin-import-errors",
            "/ui/api/admin/providers",
            "/ui/api/admin/jobs",
        ] {
            assert!(
                functions.iter().any(|function| function.path() == path),
                "{path} is not registered"
            );
        }
    }

    #[test]
    fn the_router_matches_them_segment_wise() {
        for path in [
            "/ui/api/admin/configs",
            "/ui/api/admin/plugins",
            "/ui/api/admin/plugin-import-errors",
            "/ui/api/admin/providers",
            "/ui/api/admin/jobs",
        ] {
            assert!(crate::server::is_server_fn(
                &dioxus::server::axum::http::Method::GET,
                path
            ));
        }
    }
}
