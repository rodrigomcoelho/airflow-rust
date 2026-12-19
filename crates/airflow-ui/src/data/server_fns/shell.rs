//! The shell and config server functions (`/ui/api/config`, `/ui/api/shell`).
//!
//! Auth: every function resolves the caller from the request cookie/Bearer and enforces the same
//! FAB permission as the REST route: authentication only for `config`
//! (`routes/ui/config.py:44-49`).

use dioxus::prelude::*;

use crate::data::config::UiConfig;
use crate::shell::model::ShellData;
#[cfg(feature = "server")]
use crate::shell::model::{CurrentUser, ExtraMenuItem, MENU_ITEMS};

#[cfg(feature = "server")]
use crate::data::auth;

/// `GET /ui/config` with the data-layer fields (`routes/ui/config.py:35-75`).
#[get("/ui/api/config")]
pub async fn config() -> Result<UiConfig, ServerFnError> {
    auth::authenticated().await?;
    Ok(UiConfig::from_config())
}

/// `/ui/auth/menus` + `/ui/auth/me` for the shell.
///
/// Plugin nav entries come from the client plugin catalog, like upstream. Not filled yet: the
/// `[api] theme` logo. The menus are filtered
/// with the same FAB `menu_access` permissions as `fab_auth_manager.filter_authorized_menu_items`.
/// A failed lookup falls back to the static admin menu so a transient DB error cannot blank the sidebar; page data still
/// enforces its own permissions.
#[get("/ui/api/shell")]
pub async fn shell() -> Result<ShellData, ServerFnError> {
    Ok(load_shell().await)
}

/// `GenerateTokenResponse` (`core_api/datamodels/ui/auth.py`).
#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct GenerateTokenResponse {
    pub access_token: String,
    pub token_type: String,
    pub expires_in_seconds: i64,
}

/// `POST /ui/auth/token` (`routes/ui/auth.py:75-101`): mint an API or CLI token for the caller,
/// with `[api_auth] jwt_cli_expiration_time` or `jwt_expiration_time` as its lifetime.
#[post("/ui/api/auth/token")]
pub async fn generate_token(token_type: String) -> Result<GenerateTokenResponse, ServerFnError> {
    auth::require_same_origin()?;
    let claims = auth::authenticated().await?;
    let sub = claims
        .sub
        .clone()
        .ok_or_else(|| auth::server_error(403, "Invalid JWT token"))?;
    let simple_user = airflow_auth::simple::User::from_claims(&claims)
        .filter(|_| airflow_auth::simple::enabled());
    let fab_generation = if airflow_auth::simple::enabled() {
        if simple_user.is_none() {
            return Err(auth::server_error(403, "Invalid JWT token"));
        }
        None
    } else {
        match airflow_fab::token_generation(&sub).await {
            Ok(Some(generation)) => Some(generation),
            _ => return Err(auth::server_error(403, "Invalid JWT token")),
        }
    };
    let (option, default) = match token_type.as_str() {
        "api" => ("jwt_expiration_time", 86_400),
        "cli" => ("jwt_cli_expiration_time", 3600),
        _ => {
            return Err(auth::server_error(422, "Input should be 'api' or 'cli'"));
        }
    };
    let expires_in_seconds = airflow_config::get("api_auth", option)
        .and_then(|value| value.trim().parse::<i64>().ok())
        .unwrap_or(default);
    let now = chrono::Utc::now().timestamp();
    // A Simple token carries the role and teams; a FAB one only the account id and generation.
    let access_token = match &simple_user {
        Some(user) => user.token(now, expires_in_seconds),
        None => airflow_auth::login_token_with_ttl(
            &sub,
            fab_generation.unwrap_or_default(),
            now,
            expires_in_seconds,
        ),
    }
    .map_err(|error| auth::server_error(500, error.message()))?;
    Ok(GenerateTokenResponse {
        access_token,
        token_type,
        expires_in_seconds,
    })
}

/// `AIRFLOW__RUST_UI__FIXED_NOW`: pins the fixture clock (ADR-122) so SSR relative times match
/// the frozen browser clock the parity harness sets.
#[cfg(feature = "server")]
fn fixture_clock() -> Option<chrono::DateTime<chrono::Utc>> {
    airflow_config::get("rust_ui", "fixed_now")
        .and_then(|value| chrono::DateTime::parse_from_rfc3339(value.trim()).ok())
        .map(|value| value.with_timezone(&chrono::Utc))
}

#[cfg(feature = "server")]
fn shell_base() -> ShellData {
    ShellData {
        clock: fixture_clock(),
        // `useVersionServiceGetVersion` in `Nav.tsx:96`; `/api/v2/version` needs no login.
        version: Some(airflow_version::version_info().version.to_string()),
        ..ShellData::default()
    }
}

#[cfg(feature = "server")]
async fn load_shell() -> ShellData {
    let Ok(claims) = auth::claims().await else {
        return shell_base();
    };
    let Some(user_id) = claims.sub.clone() else {
        return shell_base();
    };
    let Ok(permissions) = auth::permissions_of(&claims).await else {
        return shell_base();
    };
    // `SimpleAuthManager` names the user by its username and shows every menu entry and no extra
    // ones (`simple_auth_manager.py:403-406`, `base_auth_manager.py:952-962`). Its teams follow
    // `/ui/auth/me` (`routes/ui/auth.py:62-64`): `get_authorized_teams` only in multi-team mode.
    let simple_user = airflow_auth::simple::User::from_claims(&claims)
        .filter(|_| airflow_auth::simple::enabled());
    if airflow_auth::simple::enabled() && simple_user.is_none() {
        return shell_base();
    }
    let simple = simple_user.is_some();
    let teams = match simple_user.as_ref() {
        Some(user) if airflow_config::multi_team() => {
            airflow_api_core::teams::authorized_teams(user).await.ok()
        }
        _ => None,
    };
    let profile = match &simple_user {
        Some(user) => Some((user.username.clone(), user.username.clone())),
        None => airflow_fab::profile(&user_id).await.ok().flatten(),
    };
    let current_user = profile.map(|(username, display_name)| {
        let display_name = if display_name.trim().is_empty() {
            // `get_display_name() or get_name()`: FAB reports `" "` for a nameless user.
            username.clone()
        } else {
            display_name
        };
        CurrentUser {
            id: user_id,
            username,
            display_name,
            teams,
        }
    });
    ShellData {
        authorized_menu_items: MENU_ITEMS
            .iter()
            .filter(|item| simple || permissions.has("menu_access", menu_resource(item)))
            .map(|item| (*item).to_string())
            .collect(),
        extra_menu_items: SECURITY_MENU
            .iter()
            .filter(|(_, resource, _)| !simple && permissions.has("menu_access", resource))
            .map(|(text, _, href)| ExtraMenuItem {
                text: (*text).to_string(),
                href: (*href).to_string(),
            })
            .collect(),
        current_user,
        enable_swagger_ui: UiConfig::from_config().enable_swagger_ui,
        ..shell_base()
    }
}

/// `_MAP_MENU_ITEM_TO_FAB_RESOURCE_TYPE` (`fab_auth_manager.py:170-201`): the resource a menu
/// entry needs `menu_access` on.
#[cfg(feature = "server")]
fn menu_resource(item: &str) -> &'static str {
    match item {
        "Required Actions" => "HITL Detail",
        "Assets" => "Assets",
        "Audit Log" => "Audit Logs",
        "Config" => "Configurations",
        "Connections" => "Connections",
        "Dags" => "DAGs",
        "Dag Bundles" => "Dag Bundles",
        "Deadlines" => "DAG Runs",
        "Docs" => "Documentation",
        "Jobs" => "Jobs",
        "Plugins" => "Plugins",
        "Pools" => "Pools",
        "Providers" => "Providers",
        "Variables" => "Variables",
        "XComs" => "XComs",
        _ => "",
    }
}

/// `get_extra_menu_items` (`fab_auth_manager.py:743-778`).
#[cfg(feature = "server")]
const SECURITY_MENU: &[(&str, &str, &str)] = &[
    ("Users", "List Users", "/auth/users/list/"),
    ("Roles", "List Roles", "/auth/roles/list/"),
    ("Actions", "Actions", "/auth/actions/list/"),
    ("Resources", "Resources", "/auth/resources/list/"),
    ("Permissions", "Permission Pairs", "/auth/permissions/list/"),
];

#[cfg(all(test, feature = "server"))]
mod tests {
    use super::*;
    use crate::data::server_fns::common::test_support::{
        assert_unauthorized, request, unauthorized,
    };

    #[tokio::test]
    async fn the_config_endpoint_also_requires_authentication() {
        let error = request("/ui/api/config")
            .scope(unauthorized(config()))
            .await;
        assert_unauthorized(error);
    }

    #[tokio::test]
    async fn the_shell_falls_back_to_the_static_menu_without_a_token() {
        let shell = request("/ui/api/shell")
            .scope(shell())
            .await
            .expect("shell data");
        assert_eq!(
            shell.authorized_menu_items,
            ShellData::default().authorized_menu_items
        );
        assert!(shell.extra_menu_items.is_empty());
        assert!(shell.current_user.is_none());
    }

    #[tokio::test]
    async fn token_generation_requires_authentication() {
        let error = request("/ui/api/auth/token")
            .scope(unauthorized(generate_token("api".to_string())))
            .await;
        assert_unauthorized(error);
    }

    #[tokio::test]
    async fn token_generation_rejects_cross_site_requests() {
        use crate::data::server_fns::common::test_support::{assert_forbidden, cross_site_request};
        let error = dioxus::fullstack::FullstackContext::new(cross_site_request("POST"))
            .scope(generate_token("api".to_string()))
            .await
            .expect_err("cross-site");
        assert_forbidden(error);
    }

    #[test]
    fn the_shell_endpoints_are_registered() {
        assert!(crate::server::is_server_fn(
            &dioxus::server::axum::http::Method::POST,
            "/ui/api/auth/token"
        ));
        assert!(crate::server::is_server_fn(
            &dioxus::server::axum::http::Method::GET,
            "/ui/api/config"
        ));
        assert!(crate::server::is_server_fn(
            &dioxus::server::axum::http::Method::GET,
            "/ui/api/shell"
        ));
    }

    #[test]
    fn every_menu_item_maps_to_its_fab_resource() {
        assert_eq!(menu_resource("Required Actions"), "HITL Detail");
        assert_eq!(menu_resource("Dag Bundles"), "Dag Bundles");
        assert_eq!(menu_resource("Deadlines"), "DAG Runs");
        assert_eq!(menu_resource("Config"), "Configurations");
        assert_eq!(menu_resource("Pools"), "Pools");
        assert_eq!(menu_resource("unknown"), "");
    }
}
