//! `/ui/api/pools*` server functions, calling `airflow-api-core` in-process.
//!
//! ADR-118: server functions never call the Python fallback. Pool reads and writes go through the
//! shared application layer (`airflow_api_core::admin`, which owns the same SQL as `/api/v2`).
//!
//! Auth: every function resolves the caller from the request cookie/Bearer and enforces the
//! `Pools` FAB permission. Mutations also run the same-origin check from
//! `docs/research/ui-dioxus-fullstack.md` §2.4.

use dioxus::prelude::*;
use serde::{Deserialize, Serialize};

use airflow_ui_api::dto::admin::{PoolCollection, PoolResponse};

#[cfg(feature = "server")]
use super::common::{api_error, internal_error, pool_list_error, reject_team, ui};

#[cfg(feature = "server")]
use crate::data::auth::{self, server_error};

/// `PoolBody` (`core_api/datamodels/pools.py:98-114`).
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PoolBody {
    pub name: String,
    pub slots: i64,
    #[serde(default)]
    pub description: Option<String>,
    #[serde(default)]
    pub include_deferred: bool,
    #[serde(default)]
    pub team_name: Option<String>,
}

/// The editable fields of `PATCH /api/v2/pools/{pool_name}` plus the reference's `update_mask`:
/// `None` means "leave it alone", `clear_description` and `clear_team` write SQL NULL. The form
/// only fills the fields the user changed so two tabs editing different fields do not overwrite
/// each other.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PoolUpdate {
    pub name: String,
    #[serde(default)]
    pub slots: Option<i64>,
    #[serde(default)]
    pub description: Option<String>,
    #[serde(default)]
    pub clear_description: bool,
    #[serde(default)]
    pub include_deferred: Option<bool>,
    #[serde(default)]
    pub team_name: Option<String>,
    #[serde(default, skip_serializing_if = "is_false")]
    pub clear_team: bool,
}

fn is_false(value: &bool) -> bool {
    !*value
}

/// `GET /api/v2/pools` equivalent: the rows the reference page renders.
///
/// `query` is the same query string the REST route accepts (`limit`, `offset`, repeated
/// `order_by`, `pool_name_pattern`/`pool_name_prefix_pattern`), so the page and a bookmark
/// resolve through one parser and one SQL path.
#[get("/ui/api/pools?query")]
pub async fn pools(query: Option<String>) -> Result<PoolCollection, ServerFnError> {
    let claims = auth::require("can_read", "Pools").await?;
    let params = airflow_conn::PoolListParams::parse(query.as_deref().unwrap_or_default())
        .map_err(pool_list_error)?;
    let scope = airflow_api_core::teams::team_scope(Some(&claims));
    let pools = airflow_api_core::admin::pools_page_scoped(&params, scope.as_deref())
        .await
        .map_err(api_error)?;
    ui(pools)
}

/// `PATCH /api/v2/pools/{pool_name}` (`routes/public/pools.py:140-171`).
///
/// `PoolUpdate` carries the reference `update_mask`: only the fields the edit dialog changed are
/// written. `default_pool` keeps its description, like the upstream form's disabled textarea
/// (`PoolForm.tsx:150`).
#[patch("/ui/api/pools?pool_name")]
pub async fn update_pool(
    pool_name: String,
    body: PoolUpdate,
) -> Result<PoolResponse, ServerFnError> {
    auth::require_same_origin()?;
    auth::require("can_edit", "Pools").await?;
    reject_team(&body.team_name)?;
    if body.clear_team {
        return Err(server_error(
            400,
            "team_name is not supported by the Rust UI; multi-team deployments use the React UI",
        ));
    }
    if body.name != pool_name {
        return Err(server_error(
            400,
            "The pool name in the request body does not match the URL parameter",
        ));
    }
    let description = if pool_name == "default_pool" {
        None
    } else if body.clear_description {
        Some(None)
    } else {
        body.description.as_deref().map(Some)
    };
    if !airflow_conn::pool_exists(&pool_name)
        .await
        .map_err(internal_error)?
    {
        return Err(server_error(
            404,
            format!("The Pool with name: `{pool_name}` was not found"),
        ));
    }
    let pool = airflow_api_core::admin::update_pool(
        &pool_name,
        body.slots,
        description,
        body.include_deferred,
    )
    .await
    .map_err(api_error)?;
    ui(pool)
}

/// `POST /api/v2/pools` (`routes/public/pools.py:173-181`).
#[post("/ui/api/pools")]
pub async fn create_pool(body: PoolBody) -> Result<PoolResponse, ServerFnError> {
    auth::require_same_origin()?;
    auth::require("can_create", "Pools").await?;
    reject_team(&body.team_name)?;
    validate_pool_name(&body.name)?;

    if airflow_conn::pool_exists(&body.name)
        .await
        .map_err(internal_error)?
    {
        return Err(server_error(
            409,
            format!("The Pool with name: `{}` already exists", body.name),
        ));
    }
    let pool = airflow_api_core::admin::create_pool(
        &body.name,
        body.slots,
        body.description.as_deref(),
        body.include_deferred,
    )
    .await
    .map_err(api_error)?;
    ui(pool)
}

/// `DELETE /api/v2/pools/{pool_name}` (`routes/public/pools.py:53-81`).
///
/// The name travels as a query parameter because the Dioxus server-function macro has no
/// `{param:path}` pattern; the REST route keeps its path contract.
#[delete("/ui/api/pools?pool_name")]
pub async fn delete_pool(pool_name: String) -> Result<(), ServerFnError> {
    auth::require_same_origin()?;
    auth::require("can_delete", "Pools").await?;
    if pool_name == "default_pool" {
        return Err(server_error(400, "Default Pool can't be deleted"));
    }
    match airflow_api_core::admin::delete_pool(&pool_name)
        .await
        .map_err(api_error)?
    {
        true => Ok(()),
        false => Err(server_error(
            404,
            format!("The Pool with name: `{pool_name}` was not found"),
        )),
    }
}

/// `StringConstraints(pattern=r"\S", max_length=256)` (`core_api/datamodels/pools.py:103`).
#[cfg(feature = "server")]
fn validate_pool_name(name: &str) -> Result<(), ServerFnError> {
    if !name.chars().any(|character| !character.is_whitespace()) {
        return Err(server_error(400, "The pool name must not be blank"));
    }
    if name.chars().count() > 256 {
        return Err(server_error(
            400,
            "The pool name must be at most 256 characters",
        ));
    }
    Ok(())
}

#[cfg(all(test, feature = "server"))]
mod tests {
    use super::*;
    use crate::data::server_fns::common::test_support::{
        assert_forbidden, assert_unauthorized, cross_site_request, request, unauthorized,
    };
    use airflow_ui_api::dto::admin::PoolResponse as UiPoolResponse;
    use dioxus::fullstack::FullstackContext;

    #[test]
    fn the_ui_conversion_keeps_the_domain_bytes() {
        let domain = airflow_conn::PoolResponse {
            name: "default_pool".into(),
            slots: 128,
            description: None,
            include_deferred: false,
            occupied_slots: 1,
            running_slots: 1,
            queued_slots: 0,
            scheduled_slots: 0,
            open_slots: 127,
            deferred_slots: 0,
            team_name: None,
        };
        let convert: UiPoolResponse =
            ui(domain).expect("domain and UI DTOs are structurally equal");
        assert_eq!(convert.name, "default_pool");
        assert_eq!(convert.open_slots, 127);
    }

    #[test]
    fn blank_names_are_rejected() {
        assert!(validate_pool_name("  ").is_err());
        assert!(validate_pool_name("default_pool").is_ok());
    }

    #[test]
    fn team_names_are_rejected_until_multi_team_is_native() {
        assert!(reject_team(&Some("team".into())).is_err());
        assert!(reject_team(&None).is_ok());
    }

    #[tokio::test]
    async fn a_request_without_a_token_is_rejected_before_any_database_work() {
        let error = request("/ui/api/pools")
            .scope(unauthorized(pools(None)))
            .await;
        assert_unauthorized(error);
    }

    fn body(name: &str) -> PoolBody {
        PoolBody {
            name: name.to_string(),
            slots: 1,
            description: None,
            include_deferred: false,
            team_name: None,
        }
    }

    #[tokio::test]
    async fn cross_site_writes_are_rejected_before_auth() {
        let parts = cross_site_request("POST");
        let error = FullstackContext::new(parts)
            .scope(create_pool(body("p")))
            .await
            .expect_err("cross-site create");
        assert_forbidden(error);

        let parts = cross_site_request("PATCH");
        let error = FullstackContext::new(parts)
            .scope(update_pool(
                "p".to_string(),
                PoolUpdate {
                    name: "p".to_string(),
                    slots: None,
                    description: None,
                    clear_description: false,
                    include_deferred: None,
                    team_name: None,
                    clear_team: false,
                },
            ))
            .await
            .expect_err("cross-site update");
        assert_forbidden(error);

        let parts = cross_site_request("DELETE");
        let error = FullstackContext::new(parts)
            .scope(delete_pool("p".to_string()))
            .await
            .expect_err("cross-site delete");
        assert_forbidden(error);
    }

    #[test]
    fn strict_bodies_reject_unknown_fields() {
        let body = r#"{"name":"p","slots":1,"include_deferred":false,"extra":1}"#;
        assert!(serde_json::from_str::<PoolBody>(body).is_err());
    }
}
