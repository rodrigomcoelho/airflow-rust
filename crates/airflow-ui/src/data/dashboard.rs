//! `/ui/api/dashboard/*`: the dashboard's reads, in process against `airflow-api-core`.
//!
//! The routes mirror the reference calls (`pages/Dashboard/*.tsx`):
//! `/ui/dashboard/dag_stats`, `/ui/dashboard/historical_metrics_data`, `/api/v2/monitor/health`,
//! `/api/v2/importErrors`, `/api/v2/plugins/importErrors`, the global deadline list,
//! `/api/v2/assets/events`, the pending-HITL count and `/ui/dags?is_favorite=true`. ADR-118: no
//! server function below reaches the Python fallback.
//!
//! Authorization copies the REST dependencies: the stats/history/deadline reads need
//! `requires_access_dag(GET)`, import errors only authentication, plugin import errors the
//! `Plugins` view, asset events the `Assets` view, and the pending-HITL count `HITL Detail` and
//! `Task Instances`.

use dioxus::prelude::*;

use airflow_ui_api::dto::dags::UiDagCollection;
use airflow_ui_api::dto::dashboard::{
    AssetEventCollection, DashboardDagStats, DeadlineCollection, HealthResponse,
    HistoricalMetricData, HitlPending, ImportErrorCollection, PluginImportErrorCollection,
};

#[cfg(feature = "server")]
use crate::data::auth;

/// Every dashboard server function reports its errors in the FastAPI shape.
#[cfg(feature = "server")]
fn api_error(error: airflow_api_core::ApiError) -> ServerFnError {
    crate::data::server_fns::api_error(error)
}

/// `/ui/dashboard/dag_stats` (`core_api/routes/ui/dashboard.py:157-190`).
#[get("/ui/api/dashboard/dag_stats")]
pub async fn dag_stats() -> Result<DashboardDagStats, ServerFnError> {
    #[cfg(feature = "server")]
    {
        let permissions = auth::require_dag_read().await?;
        let readable = permissions.readable_dags();
        airflow_api_core::ui::dashboard::dag_stats(readable.as_ref())
            .await
            .map_err(api_error)
    }
    #[cfg(not(feature = "server"))]
    {
        unreachable!("the Dioxus macro replaces the body in the client build")
    }
}

/// `/ui/dashboard/historical_metrics_data` (`dashboard.py:81-155`).
#[get("/ui/api/dashboard/historical_metrics?query")]
pub async fn historical_metrics(
    query: Option<String>,
) -> Result<HistoricalMetricData, ServerFnError> {
    #[cfg(feature = "server")]
    {
        let permissions = auth::require_dag_read().await?;
        auth::require("can_read", "DAG Runs").await?;
        auth::require("can_read", "Task Instances").await?;
        let readable = permissions.readable_dags();
        let params =
            airflow_ui_api::query::QueryParams::parse(query.as_deref().unwrap_or_default());
        let start = params
            .get_raw("start_date")
            .and_then(parse_datetime)
            .ok_or_else(|| auth::server_error(422, "start_date is required"))?;
        let end = params.get_raw("end_date").and_then(parse_datetime);
        airflow_api_core::ui::dashboard::historical_metrics(start, end, readable.as_ref())
            .await
            .map_err(api_error)
    }
    #[cfg(not(feature = "server"))]
    {
        unreachable!("the Dioxus macro replaces the body in the client build")
    }
}

/// `GET /api/v2/monitor/health`, unauthenticated in the reference; the page is behind login.
#[get("/ui/api/dashboard/health")]
pub async fn health() -> Result<HealthResponse, ServerFnError> {
    #[cfg(feature = "server")]
    {
        auth::authenticated().await?;
        airflow_api_core::ui::dashboard::health()
            .await
            .map_err(api_error)
    }
    #[cfg(not(feature = "server"))]
    {
        unreachable!("the Dioxus macro replaces the body in the client build")
    }
}

/// `/api/v2/importErrors` with the same filter query.
#[get("/ui/api/dashboard/import_errors?query")]
pub async fn import_errors(query: Option<String>) -> Result<ImportErrorCollection, ServerFnError> {
    #[cfg(feature = "server")]
    {
        // `AccessView.IMPORT_ERRORS` maps to the `can_read` action on `ImportError` FAB.
        auth::require("can_read", "ImportError").await?;
        let permissions = auth::permissions().await?;
        let readable = permissions.readable_dags();
        let scope = airflow_ops::ReadScope {
            dag_ids: readable.as_ref(),
            without_dag: permissions.has("can_read", "All Import Errors"),
        };
        airflow_api_core::ui::dashboard::import_errors(query.as_deref().unwrap_or_default(), scope)
            .await
            .map_err(api_error)
    }
    #[cfg(not(feature = "server"))]
    {
        unreachable!("the Dioxus macro replaces the body in the client build")
    }
}

/// `/api/v2/plugins/importErrors`.
#[get("/ui/api/dashboard/plugin_import_errors")]
pub async fn plugin_import_errors() -> Result<PluginImportErrorCollection, ServerFnError> {
    #[cfg(feature = "server")]
    {
        auth::require("can_read", "Plugins").await?;
        airflow_api_core::ui::dashboard::plugin_import_errors()
            .await
            .map_err(api_error)
    }
    #[cfg(not(feature = "server"))]
    {
        unreachable!("the Dioxus macro replaces the body in the client build")
    }
}

/// The global deadline list (`dag_id=~`, `dag_run_id=~`).
#[get("/ui/api/dashboard/deadlines?query")]
pub async fn deadlines(query: Option<String>) -> Result<DeadlineCollection, ServerFnError> {
    #[cfg(feature = "server")]
    {
        let permissions = auth::require_dag_read().await?;
        auth::require("can_read", "DAG Runs").await?;
        let readable = permissions.readable_dags();
        let parsed = airflow_api_core::ui::dashboard::DeadlineQuery::parse(
            query.as_deref().unwrap_or_default(),
        )
        .map_err(api_error)?;
        airflow_api_core::ui::dashboard::deadlines(&parsed, readable.as_ref())
            .await
            .map_err(api_error)
    }
    #[cfg(not(feature = "server"))]
    {
        unreachable!("the Dioxus macro replaces the body in the client build")
    }
}

/// `/api/v2/assets/events` with the dashboard's six-row page.
#[get("/ui/api/dashboard/asset_events?query")]
pub async fn asset_events(query: Option<String>) -> Result<AssetEventCollection, ServerFnError> {
    #[cfg(feature = "server")]
    {
        auth::require("can_read", "Assets").await?;
        let readable = auth::permissions().await?.readable_dags();
        airflow_api_core::ui::dashboard::asset_events(
            query.as_deref().unwrap_or_default(),
            readable.as_ref(),
        )
        .await
        .map_err(api_error)
    }
    #[cfg(not(feature = "server"))]
    {
        unreachable!("the Dioxus macro replaces the body in the client build")
    }
}

/// `total_entries` of `/api/v2/dags/~/dagRuns/~/hitlDetails?response_received=false&state=…`.
#[get("/ui/api/dashboard/hitl_pending")]
pub async fn hitl_pending() -> Result<HitlPending, ServerFnError> {
    #[cfg(feature = "server")]
    {
        let permissions = auth::require_dag_access(
            "GET",
            None,
            &[
                airflow_fab::authorize::Entity::HitlDetail,
                airflow_fab::authorize::Entity::TaskInstance,
            ],
        )
        .await?;
        let readable = permissions.readable_dags();
        airflow_api_core::ui::dashboard::pending_hitl_count(readable.as_ref())
            .await
            .map_err(api_error)
    }
    #[cfg(not(feature = "server"))]
    {
        unreachable!("the Dioxus macro replaces the body in the client build")
    }
}

/// `/ui/dags?is_favorite=true&limit=10` for the Favorite Dags cards.
#[get("/ui/api/dashboard/favorite_dags")]
pub async fn favorite_dags() -> Result<UiDagCollection, ServerFnError> {
    #[cfg(feature = "server")]
    {
        let permissions = auth::require_dag_read().await?;
        let readable = permissions.readable_dags();
        let claims = auth::claims().await?;
        let pool = airflow_db::pool()
            .await
            .ok_or_else(|| auth::server_error(500, "Internal Server Error"))?;
        airflow_api_core::ui::dags::list(
            pool,
            "is_favorite=true&limit=10",
            claims.sub.as_deref(),
            readable.as_ref(),
            None,
        )
        .await
        .map_err(api_error)
    }
    #[cfg(not(feature = "server"))]
    {
        unreachable!("the Dioxus macro replaces the body in the client build")
    }
}

#[cfg(feature = "server")]
fn parse_datetime(value: &str) -> Option<chrono::DateTime<chrono::Utc>> {
    chrono::DateTime::parse_from_rfc3339(value)
        .ok()
        .map(|value| value.with_timezone(&chrono::Utc))
}
