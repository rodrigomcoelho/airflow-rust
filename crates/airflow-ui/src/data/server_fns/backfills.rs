//! `/ui/api/backfills*` server functions for the Dag backfills tab (RT-09).
//!
//! Ports the data path of `pages/Dag/Backfills/*` (Apache Airflow 3.4.0): the filtered list the
//! tab renders (`GET /ui/backfills`), the slot modal (`GET /api/v2/backfills/{id}` and
//! `/dag_runs`), the pause/unpause/cancel row actions and the run-backfill dialog's create and
//! dry-run calls. Every call answers through `airflow-api-core` in process (ADR-118), so the
//! server function and the REST route share the SQL.
//!
//! Authorization mirrors `requires_access_backfill` (`core_api/security.py:565-640`): a read
//! needs `RUN` read on the Dag, a mutation needs `RUN` write there; a path id that names no row
//! answers 404 before the write, so the two probes cannot differ. Mutations run the same-origin
//! CSRF check like the other writes.

use dioxus::prelude::*;

use airflow_ui_api::dto::backfills::{
    BackfillCollection, BackfillDagRunCollection, BackfillPostBody, BackfillResponse,
    DryRunBackfillCollection,
};

#[cfg(feature = "server")]
use crate::data::auth;
#[cfg(feature = "server")]
use crate::data::server_fns::api_error;

/// `GET /ui/backfills` with the tab's filters, ordering and pagination.
#[get("/ui/api/backfills?query")]
pub async fn backfills(query: Option<String>) -> Result<BackfillCollection, ServerFnError> {
    #[cfg(feature = "server")]
    {
        let readable = readable_dags().await?;
        airflow_api_core::ui::backfills::list(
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

/// `GET /ui/backfills/{backfill_id}`.
#[get("/ui/api/backfills/{backfill_id}")]
pub async fn backfill(backfill_id: i32) -> Result<BackfillResponse, ServerFnError> {
    #[cfg(feature = "server")]
    {
        authorize_backfill(backfill_id, "GET").await?;
        airflow_api_core::ui::backfills::get(backfill_id)
            .await
            .map_err(api_error)?
            .ok_or_else(not_found)
    }
    #[cfg(not(feature = "server"))]
    {
        unreachable!("the Dioxus macro replaces the body in the client build")
    }
}

/// `GET /ui/backfills/{backfill_id}/dag_runs`: the slots of the modal.
#[get("/ui/api/backfills/{backfill_id}/dag_runs?query")]
pub async fn backfill_dag_runs(
    backfill_id: i32,
    query: Option<String>,
) -> Result<BackfillDagRunCollection, ServerFnError> {
    #[cfg(feature = "server")]
    {
        authorize_backfill(backfill_id, "GET").await?;
        airflow_api_core::ui::backfills::dag_runs(backfill_id, query.as_deref().unwrap_or_default())
            .await
            .map_err(api_error)?
            .ok_or_else(not_found)
    }
    #[cfg(not(feature = "server"))]
    {
        unreachable!("the Dioxus macro replaces the body in the client build")
    }
}

/// `PUT /ui/backfills/{backfill_id}/pause`.
#[put("/ui/api/backfills/{backfill_id}/pause")]
pub async fn pause_backfill(backfill_id: i32) -> Result<BackfillResponse, ServerFnError> {
    #[cfg(feature = "server")]
    {
        auth::require_same_origin()?;
        authorize_backfill(backfill_id, "PUT").await?;
        airflow_api_core::ui::backfills::set_paused(backfill_id, true)
            .await
            .map_err(api_error)
    }
    #[cfg(not(feature = "server"))]
    {
        unreachable!("the Dioxus macro replaces the body in the client build")
    }
}

/// `PUT /ui/backfills/{backfill_id}/unpause`.
#[put("/ui/api/backfills/{backfill_id}/unpause")]
pub async fn unpause_backfill(backfill_id: i32) -> Result<BackfillResponse, ServerFnError> {
    #[cfg(feature = "server")]
    {
        auth::require_same_origin()?;
        authorize_backfill(backfill_id, "PUT").await?;
        airflow_api_core::ui::backfills::set_paused(backfill_id, false)
            .await
            .map_err(api_error)
    }
    #[cfg(not(feature = "server"))]
    {
        unreachable!("the Dioxus macro replaces the body in the client build")
    }
}

/// `PUT /ui/backfills/{backfill_id}/cancel`.
#[put("/ui/api/backfills/{backfill_id}/cancel")]
pub async fn cancel_backfill(backfill_id: i32) -> Result<BackfillResponse, ServerFnError> {
    #[cfg(feature = "server")]
    {
        auth::require_same_origin()?;
        authorize_backfill(backfill_id, "PUT").await?;
        airflow_api_core::ui::backfills::cancel(backfill_id)
            .await
            .map_err(api_error)
    }
    #[cfg(not(feature = "server"))]
    {
        unreachable!("the Dioxus macro replaces the body in the client build")
    }
}

/// `POST /ui/backfills`: the run-backfill dialog's create.
#[post("/ui/api/backfills")]
pub async fn create_backfill(body: BackfillPostBody) -> Result<BackfillResponse, ServerFnError> {
    #[cfg(feature = "server")]
    {
        auth::require_same_origin()?;
        let user_name = authorize_dag(&body.dag_id, "POST").await?;
        airflow_api_core::ui::backfills::create(&body, &user_name)
            .await
            .map_err(api_error)
    }
    #[cfg(not(feature = "server"))]
    {
        unreachable!("the Dioxus macro replaces the body in the client build")
    }
}

/// `POST /ui/backfills/dry_run`: the dialog's preview, no writes.
#[post("/ui/api/backfills/dry_run")]
pub async fn dry_run_backfill(
    body: BackfillPostBody,
) -> Result<DryRunBackfillCollection, ServerFnError> {
    #[cfg(feature = "server")]
    {
        authorize_dag(&body.dag_id, "POST").await?;
        airflow_api_core::ui::backfills::dry_run(&body)
            .await
            .map_err(api_error)
    }
    #[cfg(not(feature = "server"))]
    {
        unreachable!("the Dioxus macro replaces the body in the client build")
    }
}

#[cfg(feature = "server")]
fn not_found() -> ServerFnError {
    auth::server_error(404, "Backfill not found")
}

/// The readable Dag ids for the list; `None` means the caller reads every Dag.
#[cfg(feature = "server")]
async fn readable_dags() -> Result<Option<std::collections::HashSet<String>>, ServerFnError> {
    let claims = auth::claims().await?;
    let user_id = claims
        .sub
        .clone()
        .ok_or_else(|| auth::server_error(401, "Not authenticated"))?;
    let permissions = airflow_fab::authorize::Permissions::load(&user_id)
        .await
        .map_err(|_| auth::server_error(500, "Internal Server Error"))?;
    if !permissions.can_read_any_dag() || !permissions.has("can_read", "DAG Runs") {
        return Err(auth::server_error(403, "Forbidden"));
    }
    Ok(permissions.readable_dags())
}

/// `requires_access_backfill(method)` for an id in the path.
#[cfg(feature = "server")]
async fn authorize_backfill(backfill_id: i32, method: &str) -> Result<(), ServerFnError> {
    let claims = auth::claims().await?;
    let user_id = claims
        .sub
        .clone()
        .ok_or_else(|| auth::server_error(401, "Not authenticated"))?;
    let dag_id = airflow_api_core::ui::backfills::dag_id(backfill_id)
        .await
        .map_err(api_error)?
        .ok_or_else(not_found)?;
    let permissions = airflow_fab::authorize::Permissions::load(&user_id)
        .await
        .map_err(|_| auth::server_error(500, "Internal Server Error"))?;
    if airflow_fab::authorize::authorize_dag(
        &permissions,
        method,
        Some(&dag_id),
        airflow_fab::authorize::Entity::Run,
    ) {
        Ok(())
    } else if method != "GET"
        && airflow_fab::authorize::authorize_dag(
            &permissions,
            "GET",
            Some(&dag_id),
            airflow_fab::authorize::Entity::Run,
        )
    {
        Err(auth::server_error(403, "Forbidden"))
    } else {
        Err(not_found())
    }
}

/// `requires_access_backfill(method)` for the Dag named in the body; returns the display name the
/// create stamps on the row.
#[cfg(feature = "server")]
async fn authorize_dag(dag_id: &str, method: &str) -> Result<String, ServerFnError> {
    let claims = auth::claims().await?;
    let user_id = claims
        .sub
        .clone()
        .ok_or_else(|| auth::server_error(401, "Not authenticated"))?;
    let permissions = airflow_fab::authorize::Permissions::load(&user_id)
        .await
        .map_err(|_| auth::server_error(500, "Internal Server Error"))?;
    if !airflow_fab::authorize::authorize_dag(
        &permissions,
        method,
        Some(dag_id),
        airflow_fab::authorize::Entity::Run,
    ) {
        return Err(auth::server_error(403, "Forbidden"));
    }
    Ok(user_id)
}

#[cfg(all(test, feature = "server"))]
mod tests {
    use super::*;
    use crate::data::server_fns::common::test_support::unauthorized;

    #[tokio::test]
    async fn every_call_requires_authentication_before_any_work() {
        for future in [
            unauthorized(backfills(None)).await,
            unauthorized(backfill(1)).await,
            unauthorized(backfill_dag_runs(1, None)).await,
            unauthorized(pause_backfill(1)).await,
            unauthorized(unpause_backfill(1)).await,
            unauthorized(cancel_backfill(1)).await,
        ] {
            match future {
                ServerFnError::ServerError { code, .. } => assert_eq!(code, 401),
                other => panic!("expected a 401, got {other:?}"),
            }
        }
    }

    #[test]
    fn the_backfill_endpoints_are_registered() {
        use dioxus::server::ServerFunction;

        let paths: Vec<(String, String)> = ServerFunction::collect()
            .iter()
            .map(|function| (function.method().to_string(), function.path().to_string()))
            .collect();
        for (method, path) in [
            ("GET", "/ui/api/backfills"),
            ("GET", "/ui/api/backfills/{backfill_id}"),
            ("GET", "/ui/api/backfills/{backfill_id}/dag_runs"),
            ("PUT", "/ui/api/backfills/{backfill_id}/pause"),
            ("PUT", "/ui/api/backfills/{backfill_id}/unpause"),
            ("PUT", "/ui/api/backfills/{backfill_id}/cancel"),
            ("POST", "/ui/api/backfills"),
            ("POST", "/ui/api/backfills/dry_run"),
        ] {
            assert!(
                paths.iter().any(|(m, p)| m == method && p == path),
                "{method} {path} is not registered"
            );
        }
    }
}
