//! `/ui/api/dag_bundles*` server functions (RT-28), calls into `airflow-api-core`.
//!
//! Auth matches `GET /dagBundles*` (`requires_access_dag_bundles()`): `can_read` on the
//! `Dag Bundles` resource. The caller's team scope is passed to the native read.

use dioxus::prelude::*;

use airflow_ui_api::dto::bundles::{DagBundleCollection, DagBundleDetail, DagBundleFileCollection};

/// `GET /api/v2/dagBundles` with pagination and ordering.
#[get("/ui/api/dag_bundles?query")]
pub async fn dag_bundles(query: Option<String>) -> Result<DagBundleCollection, ServerFnError> {
    #[cfg(feature = "server")]
    {
        use crate::data::{auth, server_fns};

        let permissions = auth::require_dag_bundles_read().await?;
        let bundle_teams = permissions.readable_bundle_teams();
        airflow_api_core::ui::bundles::bundles(
            query.as_deref().unwrap_or_default(),
            bundle_teams.as_ref(),
        )
        .await
        .map_err(server_fns::api_error)
    }
    #[cfg(not(feature = "server"))]
    {
        unreachable!("the Dioxus macro replaces the body in the client build")
    }
}

/// `GET /api/v2/dagBundles/{bundle_name}`.
#[get("/ui/api/dag_bundles/{bundle_name}")]
pub async fn dag_bundle(bundle_name: String) -> Result<DagBundleDetail, ServerFnError> {
    #[cfg(feature = "server")]
    {
        use crate::data::{auth, server_fns};

        let permissions = auth::require_dag_bundles_read().await?;
        let bundle_teams = permissions.readable_bundle_teams();
        airflow_api_core::ui::bundles::bundle(&bundle_name, bundle_teams.as_ref())
            .await
            .map_err(server_fns::api_error)
    }
    #[cfg(not(feature = "server"))]
    {
        unreachable!("the Dioxus macro replaces the body in the client build")
    }
}

/// `GET /api/v2/dagBundles/{bundle_name}/files` with pagination.
#[get("/ui/api/dag_bundles/{bundle_name}/files?query")]
pub async fn dag_bundle_files(
    bundle_name: String,
    query: Option<String>,
) -> Result<DagBundleFileCollection, ServerFnError> {
    #[cfg(feature = "server")]
    {
        use crate::data::{auth, server_fns};

        let permissions = auth::require_dag_bundles_read().await?;
        let bundle_teams = permissions.readable_bundle_teams();
        airflow_api_core::ui::bundles::files(
            query.as_deref().unwrap_or_default(),
            &bundle_name,
            bundle_teams.as_ref(),
        )
        .await
        .map_err(server_fns::api_error)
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
    async fn every_read_requires_authentication_before_any_work() {
        for future in [
            unauthorized(dag_bundles(None)).await,
            unauthorized(dag_bundle("ui_parity".to_string())).await,
            unauthorized(dag_bundle_files("ui_parity".to_string(), None)).await,
        ] {
            match future {
                ServerFnError::ServerError { code, .. } => assert_eq!(code, 401),
                other => panic!("expected a 401, got {other:?}"),
            }
        }
    }
}
