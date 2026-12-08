//! `/ui/api/dag_bundles*` server functions (RT-28), calls into `airflow-api-core`.
//!
//! Auth matches `GET /dagBundles*` (`requires_access_dag(method="GET")`): the global `DAGs` read
//! or a per-Dag grant. The readable-Dag scope and the two import-error views are passed to the
//! native read, which applies the same filtering as the reference.

use dioxus::prelude::*;

use airflow_ui_api::dto::bundles::{DagBundleCollection, DagBundleDetail, DagBundleFileCollection};

/// `GET /api/v2/dagBundles` with pagination and ordering.
#[get("/ui/api/dag_bundles?query")]
pub async fn dag_bundles(query: Option<String>) -> Result<DagBundleCollection, ServerFnError> {
    #[cfg(feature = "server")]
    {
        use crate::data::{auth, server_fns};

        let permissions = auth::require_dag_read().await?;
        let readable = permissions.readable_dags();
        airflow_api_core::ui::bundles::bundles(
            query.as_deref().unwrap_or_default(),
            readable.as_ref(),
            permissions.has("can_read", "ImportError"),
            permissions.has("can_read", "All Import Errors"),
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

        let permissions = auth::require_dag_read().await?;
        let readable = permissions.readable_dags();
        airflow_api_core::ui::bundles::bundle(
            &bundle_name,
            readable.as_ref(),
            permissions.has("can_read", "ImportError"),
            permissions.has("can_read", "All Import Errors"),
        )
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

        let permissions = auth::require_dag_read().await?;
        let readable = permissions.readable_dags();
        airflow_api_core::ui::bundles::files(
            query.as_deref().unwrap_or_default(),
            &bundle_name,
            readable.as_ref(),
            permissions.has("can_read", "ImportError"),
            permissions.has("can_read", "All Import Errors"),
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
