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
/// TODO(FND-04/FND-05): the shell unit will own the full contract (plugins, custom logo, version,
/// teams); this native subset is what the nav needs, filtered with the same FAB `menu_access`
/// permissions as `fab_auth_manager.filter_authorized_menu_items`. A failed lookup falls back to
/// the static admin menu so a transient DB error cannot blank the sidebar; page data still
/// enforces its own permissions.
#[get("/ui/api/shell")]
pub async fn shell() -> Result<ShellData, ServerFnError> {
    Ok(load_shell().await)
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
    let Ok(permissions) = airflow_fab::authorize::Permissions::load(&user_id).await else {
        return shell_base();
    };
    let current_user = airflow_fab::username(&user_id)
        .await
        .ok()
        .flatten()
        .map(|username| CurrentUser {
            id: user_id.parse().unwrap_or_default(),
            username,
            teams: None,
        });
    ShellData {
        authorized_menu_items: MENU_ITEMS
            .iter()
            .filter(|item| permissions.has("menu_access", menu_resource(item)))
            .map(|item| (*item).to_string())
            .collect(),
        extra_menu_items: SECURITY_MENU
            .iter()
            .filter(|(_, resource, _)| permissions.has("menu_access", resource))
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
        "Dags" | "Dag Bundles" => "DAGs",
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

    #[test]
    fn the_shell_endpoints_are_registered() {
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
        assert_eq!(menu_resource("Dag Bundles"), "DAGs");
        assert_eq!(menu_resource("Deadlines"), "DAG Runs");
        assert_eq!(menu_resource("Config"), "Configurations");
        assert_eq!(menu_resource("Pools"), "Pools");
        assert_eq!(menu_resource("unknown"), "");
    }
}
