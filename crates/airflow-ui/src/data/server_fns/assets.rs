//! `/ui/api/assets*` server functions.
//!
//! The list read mirrors `GET /ui/assets` (`routes/ui/assets.py:53-128`) and the writes mirror
//! `POST /api/v2/assets/events` and `POST /api/v2/assets/{id}/materialize`
//! (`routes/public/assets.py:391-520`). The SQL stays in `airflow-assets` and the shared
//! application layer is `airflow-api-core::ui::assets`.
//!
//! The list requires `Assets` and `Asset Aliases` reads because every row embeds its aliases.
//! Mutations run the same-origin check and the FAB `Assets` create grant; materializing also
//! checks the Dag-run grant the REST route applies.

use dioxus::prelude::*;

use airflow_ui_api::dto::assets::{AssetCollection, AssetEventResponse, CreateAssetEventBody};

#[cfg(feature = "server")]
use super::common::api_error;
#[cfg(feature = "server")]
use crate::data::auth::{self, server_error};

/// `GET /ui/assets` equivalent: the rows the assets page renders, with the group, event and
/// last-event filters of the reference list route.
#[get("/ui/api/assets?query")]
pub async fn assets(query: Option<String>) -> Result<AssetCollection, ServerFnError> {
    // `GET /ui/assets` requires both resources because the rows embed their aliases
    // (`routes/ui/assets.py:66-72`).
    auth::require("can_read", "Assets").await?;
    auth::require("can_read", "Asset Aliases").await?;
    let readable = auth::permissions().await?.readable_dags();
    airflow_api_core::ui::assets::assets(query.as_deref().unwrap_or_default(), readable.as_ref())
        .await
        .map_err(api_error)
}

/// `POST /api/v2/assets/events` (`routes/public/assets.py:391-433`), the dialog's manual event.
#[post("/ui/api/assets/events")]
pub async fn create_asset_event(
    body: CreateAssetEventBody,
) -> Result<AssetEventResponse, ServerFnError> {
    auth::require_same_origin()?;
    auth::require("can_create", "Assets").await?;
    airflow_api_core::ui::assets::create_asset_event(&body)
        .await
        .map_err(api_error)
}

/// `POST /api/v2/assets/{asset_id}/materialize` (`routes/public/assets.py:436-520`).
///
/// The dialog's trigger form is not part of this unit: the run is created with the reference
/// defaults (generated run id, logical date now, empty conf). The Dag-run grant is the same check
/// the REST route applies before starting the materialization.
#[post("/ui/api/assets/materialize?asset_id")]
pub async fn materialize_asset(asset_id: i32) -> Result<String, ServerFnError> {
    auth::require_same_origin()?;
    let claims = auth::require("can_create", "Assets").await?;
    let user_id = claims
        .sub
        .clone()
        .ok_or_else(|| server_error(401, "Not authenticated"))?;
    let permissions = airflow_fab::authorize::Permissions::load(&user_id)
        .await
        .map_err(|_| server_error(500, "Internal Server Error"))?;
    let readable = permissions.readable_dags();
    let dag_id = airflow_api_core::ui::assets::materializing_dag(asset_id, readable.as_ref())
        .await
        .map_err(api_error)?;
    if !airflow_fab::authorize::authorize_dag(
        &permissions,
        "POST",
        Some(&dag_id),
        airflow_fab::authorize::Entity::Run,
    ) {
        return Err(server_error(
            403,
            format!(
                "User is not authorized to trigger a run for Dag: {dag_id} that materializes this asset"
            ),
        ));
    }
    airflow_api_core::ui::assets::materialize(&dag_id, b"{}", Some(&user_id))
        .await
        .map_err(api_error)
}
