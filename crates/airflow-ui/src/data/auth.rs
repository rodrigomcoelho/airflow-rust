//! The request principal and the permission check shared by every server function.
//!
//! Sources:
//! - `airflow-api-server/src/auth.rs` (REST token extraction and `authorize`): the server
//!   functions must enforce the same FAB `(action, resource)` permission as the REST route.
//! - `airflow-core/src/airflow/api_fastapi/core_api/security.py` and the FAB auth manager
//!   (`providers/fab/.../fab_auth_manager.py:456-514,786-805`), through
//!   `crates/airflow-fab/src/authorize.rs`.
//! - `docs/research/ui-dioxus-fullstack.md` §2.4: cookie forwarding and the CSRF rule for
//!   mutating server functions.
//!
//! The token is not re-sent anywhere: server functions call `airflow-api-core` in-process, so
//! "forwarding the cookie" means resolving the same principal from the incoming request and
//! authorizing with it. The middleware side (`refresh_jwt`) puts that principal in the request
//! extensions; this module falls back to verifying the headers when a probe calls a function
//! without the middleware.

use dioxus::fullstack::FullstackContext;
use dioxus::prelude::ServerFnError;
use dioxus::server::axum::http::{HeaderMap, header};

use airflow_auth::Claims;
pub use airflow_fab::authorize::Entity;

/// The authenticated user resolved by [`crate::data::middleware::refresh_jwt`].
#[derive(Clone, Debug)]
pub struct CurrentUser(pub Claims);

/// A `FastAPI`-shaped error carried by a Dioxus server function.
pub fn server_error(code: u16, message: impl Into<String>) -> ServerFnError {
    ServerFnError::ServerError {
        message: message.into(),
        code,
        details: None,
    }
}

fn unauthenticated() -> ServerFnError {
    server_error(401, "Not authenticated")
}

fn bearer_token(headers: &HeaderMap) -> Option<String> {
    headers
        .get(header::AUTHORIZATION)
        .and_then(|value| value.to_str().ok())
        .and_then(airflow_auth::bearer)
        .map(str::to_string)
}

/// `SimpleAllAdminMiddleware` adds an anonymous admin Bearer when the request has no
/// `Authorization` header (`simple/middleware.py:32-44`); it wins over the cookie.
fn all_admin_token(headers: &HeaderMap) -> Option<String> {
    if headers.contains_key(header::AUTHORIZATION)
        || !airflow_auth::simple::enabled()
        || !airflow_auth::simple::all_admins()
    {
        return None;
    }
    let ttl = airflow_config::get("api_auth", "jwt_expiration_time")
        .and_then(|value| value.trim().parse().ok())
        .unwrap_or(86_400);
    airflow_auth::simple::User::anonymous_admin()
        .token(chrono::Utc::now().timestamp(), ttl)
        .ok()
}

/// `auth.rs::token`: an all-admins Bearer, `Authorization: Bearer`, then the `_token` cookie.
pub fn token_from_headers(headers: &HeaderMap) -> Option<String> {
    all_admin_token(headers)
        .or_else(|| bearer_token(headers))
        .or_else(|| cookie_token(headers).filter(|token| !token.is_empty()))
}

/// The `_token` cookie alone, as the refresh middleware reads it (`refresh_token.py:70-75`): the
/// first one across all Cookie headers (most specific path first), even when empty.
pub fn cookie_token(headers: &HeaderMap) -> Option<String> {
    airflow_auth::token_cookies(
        headers
            .get_all(header::COOKIE)
            .iter()
            .filter_map(|value| value.to_str().ok()),
    )
    .into_iter()
    .next()
}

fn request_headers() -> Result<HeaderMap, ServerFnError> {
    let Some(context) = FullstackContext::current() else {
        return Err(unauthenticated());
    };
    Ok(context.parts_mut().headers.clone())
}

/// The configured JWT settings for middleware tests, once per test binary.
#[cfg(test)]
pub(crate) fn configure_test_jwt() {
    static ONCE: std::sync::Once = std::sync::Once::new();
    ONCE.call_once(|| unsafe {
        std::env::set_var("AIRFLOW__API_AUTH__JWT_SECRET", "ui-data-test-secret");
        std::env::set_var("AIRFLOW__API_AUTH__JWT_AUDIENCE", "apache-airflow");
        std::env::remove_var("AIRFLOW__API_AUTH__JWT_ISSUER");
    });
}

/// The verified, non-revoked claims of a token, or the reference's status and `detail`
/// (`core_api/security.py:124-133`).
pub(crate) async fn verified(token: &str) -> Result<Claims, (u16, &'static str)> {
    let claims = airflow_auth::verify(token).map_err(|err| err.rejection())?;
    airflow_fab::accept(&claims).await?;
    Ok(claims)
}

/// The verified, non-revoked claims of the request. A Bearer token wins over the cookie the
/// middleware verified (`core_api/security.py:156-170`); without the middleware (a direct test or
/// a mount that skipped the layer) the cookie is verified here.
pub async fn claims() -> Result<Claims, ServerFnError> {
    let Some(context) = FullstackContext::current() else {
        return Err(unauthenticated());
    };
    let headers = context.parts_mut().headers.clone();
    if let Some(token) = all_admin_token(&headers) {
        return verified(&token)
            .await
            .map_err(|(code, message)| server_error(code, message));
    }
    if bearer_token(&headers).is_none()
        && let Some(user) = context.extension::<CurrentUser>()
    {
        return Ok(user.0);
    }
    let token = token_from_headers(&headers).ok_or_else(unauthenticated)?;
    verified(&token)
        .await
        .map_err(|(code, message)| server_error(code, message))
}

/// `requires_authenticated()`: a valid principal is enough (`routes/ui/config.py:44-49`).
pub async fn authenticated() -> Result<Claims, ServerFnError> {
    claims().await
}

/// `requires_access_*`: authenticate, load the FAB permission set and require
/// `(action, resource)`.
pub async fn require(action: &str, resource: &str) -> Result<Claims, ServerFnError> {
    let claims = claims().await?;
    let permissions = permissions_of(&claims).await?;
    if !permissions.has(action, resource) {
        return Err(server_error(403, "Forbidden"));
    }
    Ok(claims)
}

/// The permission set of the token's user: FAB's, or the Simple role's narrowed to the user's
/// teams (`Permissions::for_claims`).
pub async fn permissions_of(
    claims: &Claims,
) -> Result<airflow_fab::authorize::Permissions, ServerFnError> {
    airflow_fab::authorize::Permissions::for_claims(claims)
        .await
        .map_err(|_| server_error(500, "Internal Server Error"))
}

/// The caller's permission set, for pages that need the readable-Dag scope.
pub async fn permissions() -> Result<airflow_fab::authorize::Permissions, ServerFnError> {
    permissions_of(&claims().await?).await
}

/// `requires_access_dag(method="GET")`: the global `DAGs` read or any per-Dag read.
pub async fn require_dag_read() -> Result<airflow_fab::authorize::Permissions, ServerFnError> {
    let permissions = permissions().await?;
    if !permissions.can_read_any_dag() {
        return Err(server_error(403, "Forbidden"));
    }
    Ok(permissions)
}

/// `requires_access_dag_bundles()`: `can_read` on the `Dag Bundles` resource.
pub async fn require_dag_bundles_read() -> Result<airflow_fab::authorize::Permissions, ServerFnError>
{
    let permissions = permissions().await?;
    if !permissions.has("can_read", "Dag Bundles") {
        return Err(server_error(403, "Forbidden"));
    }
    Ok(permissions)
}

/// `requires_access_dag(method, access_entity, dag_id)` for every entity in `entities`.
///
/// `None` and `~` name no Dag: a read then needs any Dag read (`security.py:213-215`) and the
/// caller must narrow the rows with `readable_dags()`. A team-restricted Simple caller's role
/// check runs before the team check: a list with no readable Dag still passes (the handlers
/// filter by `readable_dags()`), and a missing concrete Dag passes too so the handler answers
/// 404 (or the reference's empty payload). Another team's existing Dag stays forbidden.
pub async fn require_dag_access(
    method: &str,
    dag_id: Option<&str>,
    entities: &[airflow_fab::authorize::Entity],
) -> Result<airflow_fab::authorize::Permissions, ServerFnError> {
    let permissions = permissions().await?;
    if dag_access(&permissions, method, dag_id, entities)
        || airflow_fab::authorize::missing_dag_allowed(
            &permissions,
            method,
            dag_id.filter(|dag_id| *dag_id != "~"),
        )
        .await
        .unwrap_or(false)
    {
        return Ok(permissions);
    }
    Err(server_error(403, "Forbidden"))
}

/// `[core] multi_team` with the SimpleAuthManager (the only manager with team rows).
pub(crate) fn multi_team_simple() -> bool {
    airflow_auth::simple::enabled() && airflow_config::multi_team()
}

/// The teams whose team-scoped plugins a caller may see (`GET /api/v2/plugins` in 3.4.1):
/// `None` outside Simple + multi-team (every plugin), `Some(authorized)` inside it.
pub(crate) async fn plugin_teams(claims: &Claims) -> Result<Option<Vec<String>>, ServerFnError> {
    if !multi_team_simple() {
        return Ok(None);
    }
    let Some(user) = airflow_auth::simple::User::from_claims(claims) else {
        return Err(server_error(403, "Invalid JWT token"));
    };
    airflow_api_core::teams::authorized_teams(&user)
        .await
        .map(Some)
        .map_err(|_| server_error(500, "Internal Server Error"))
}

/// [`require_one_dag`] with the Simple team-restricted wildcard: the reference maps `~` to no Dag
/// (`requires_access_dag`), so the role check passes and the handler applies the readable scope.
/// FAB keeps the existing 403 for a wildcard single-Dag read.
pub async fn require_dag_or_wildcard(
    method: &str,
    dag_id: &str,
    entities: &[Entity],
) -> Result<airflow_fab::authorize::Permissions, ServerFnError> {
    let permissions = require_dag_access(method, Some(dag_id), entities).await?;
    if dag_id == "~"
        && permissions.readable_dags().is_some()
        && !permissions.missing_dag_role_allowed(method)
    {
        return Err(server_error(403, "Forbidden"));
    }
    Ok(permissions)
}

/// [`require_dag_access`] for a function about one Dag. The core reads take `~` as every Dag, so it
/// passes with the global read only.
pub async fn require_one_dag(
    method: &str,
    dag_id: &str,
    entities: &[Entity],
) -> Result<airflow_fab::authorize::Permissions, ServerFnError> {
    let permissions = require_dag_access(method, Some(dag_id), entities).await?;
    if dag_id == "~" && permissions.readable_dags().is_some() {
        return Err(server_error(403, "Forbidden"));
    }
    Ok(permissions)
}

/// The pure part of [`require_dag_access`]; an empty `entities` authorizes the Dag itself.
fn dag_access(
    permissions: &airflow_fab::authorize::Permissions,
    method: &str,
    dag_id: Option<&str>,
    entities: &[airflow_fab::authorize::Entity],
) -> bool {
    use airflow_fab::authorize::{Entity, authorize_dag};

    let dag_id = dag_id.filter(|dag_id| *dag_id != "~");
    let entities = if entities.is_empty() {
        &[Entity::None]
    } else {
        entities
    };
    entities
        .iter()
        .all(|entity| authorize_dag(permissions, method, dag_id, *entity))
}

/// Rejects a mutating request that a browser marks as cross-origin.
///
/// SameSite=Lax already keeps the cookie off cross-site POSTs; this is the explicit check from
/// `docs/research/ui-dioxus-fullstack.md` §2.4 so a future cookie-policy change cannot silently
/// turn the mutations into CSRF targets. A request with neither `Sec-Fetch-Site` nor `Origin` is
/// a non-browser client (Bearer token or CLI) and is allowed.
pub fn require_same_origin() -> Result<(), ServerFnError> {
    let headers = request_headers()?;
    if same_origin(&headers) {
        Ok(())
    } else {
        Err(server_error(403, "Forbidden"))
    }
}

/// The pure part of [`require_same_origin`], unit tested without a request.
pub fn same_origin(headers: &HeaderMap) -> bool {
    if let Some(site) = headers
        .get("sec-fetch-site")
        .and_then(|value| value.to_str().ok())
    {
        return matches!(site, "same-origin" | "none");
    }
    let Some(origin) = headers
        .get(header::ORIGIN)
        .and_then(|value| value.to_str().ok())
    else {
        return true;
    };
    let Some(host) = headers
        .get(header::HOST)
        .and_then(|value| value.to_str().ok())
    else {
        return false;
    };
    origin_authority(origin).is_some_and(|authority| authority.eq_ignore_ascii_case(host))
}

fn origin_authority(origin: &str) -> Option<&str> {
    if origin == "null" {
        return None;
    }
    let (_, rest) = origin.split_once("://")?;
    Some(rest.split('/').next().unwrap_or(rest))
}

#[cfg(test)]
mod tests {
    use super::*;
    use dioxus::server::axum::http::Request;

    fn headers(pairs: &[(&str, &str)]) -> HeaderMap {
        let mut builder = Request::builder();
        for (name, value) in pairs {
            builder = builder.header(*name, *value);
        }
        builder.body(()).unwrap().into_parts().0.headers
    }

    #[test]
    fn dag_access_needs_every_entity_and_the_dag_itself() {
        use airflow_fab::authorize::{Entity, Permissions};

        let one_dag: Permissions = [
            ("can_read", "DAG:a"),
            ("can_read", "DAG Runs"),
            ("can_read", "Task Instances"),
        ]
        .into_iter()
        .collect();
        let run_and_ti = [Entity::Run, Entity::TaskInstance];
        assert!(dag_access(&one_dag, "GET", Some("a"), &[]));
        assert!(dag_access(&one_dag, "GET", Some("a"), &run_and_ti));
        assert!(!dag_access(&one_dag, "GET", Some("b"), &run_and_ti));
        assert!(!dag_access(&one_dag, "GET", Some("b"), &[]));
        assert!(!dag_access(
            &one_dag,
            "GET",
            Some("a"),
            &[Entity::Run, Entity::Xcom]
        ));
        assert!(!dag_access(&one_dag, "PUT", Some("a"), &[]));
        // A wildcard read needs any Dag read; the caller narrows the rows.
        assert!(dag_access(&one_dag, "GET", Some("~"), &[Entity::Run]));
        assert!(dag_access(&one_dag, "GET", None, &[Entity::Run]));

        let no_dag: Permissions = [("can_read", "DAG Runs")].into_iter().collect();
        assert!(!dag_access(&no_dag, "GET", None, &[Entity::Run]));

        let global: Permissions = [("can_read", "DAGs")].into_iter().collect();
        assert!(dag_access(&global, "GET", Some("b"), &[]));
        assert!(!dag_access(&global, "GET", Some("b"), &[Entity::Xcom]));
    }

    #[test]
    fn hitl_reads_need_hitl_detail_and_task_instance() {
        use airflow_fab::authorize::{Entity, Permissions};

        let entities = [Entity::HitlDetail, Entity::TaskInstance];
        let grants = [
            ("can_read", "DAG:a"),
            ("can_read", "HITL Detail"),
            ("can_read", "DAG Runs"),
            ("can_read", "Task Instances"),
        ];
        let allowed = |items: &[(&str, &str)]| {
            let permissions: Permissions = items.iter().copied().collect();
            dag_access(&permissions, "GET", Some("a"), &entities)
        };
        assert!(allowed(&grants));
        for missing in grants {
            let remaining: Vec<_> = grants
                .iter()
                .copied()
                .filter(|grant| *grant != missing)
                .collect();
            assert!(!allowed(&remaining), "missing {missing:?}");
        }
        let permissions: Permissions = grants.iter().copied().collect();
        assert!(dag_access(&permissions, "GET", None, &entities));
    }

    #[test]
    fn bearer_wins_over_the_cookie() {
        let headers = headers(&[
            ("authorization", "Bearer abc"),
            ("cookie", "a=1; _token=xyz; b=2"),
        ]);
        assert_eq!(token_from_headers(&headers).as_deref(), Some("abc"));
        assert_eq!(cookie_token(&headers).as_deref(), Some("xyz"));
    }

    #[test]
    fn the_cookie_is_used_when_there_is_no_bearer() {
        let headers = headers(&[("cookie", "_token=xyz")]);
        assert_eq!(token_from_headers(&headers).as_deref(), Some("xyz"));
    }

    #[test]
    fn missing_credentials_are_none() {
        assert_eq!(token_from_headers(&headers(&[])), None);
        assert_eq!(cookie_token(&headers(&[("cookie", "a=1")])), None);
    }

    #[test]
    fn the_first_token_cookie_wins_across_headers() {
        let h = headers(&[("cookie", "_token=first; _token=second")]);
        assert_eq!(cookie_token(&h).as_deref(), Some("first"));
        assert_eq!(token_from_headers(&h).as_deref(), Some("first"));

        let h = headers(&[("cookie", "a=1"), ("cookie", "_token=from-second")]);
        assert_eq!(cookie_token(&h).as_deref(), Some("from-second"));
        assert_eq!(token_from_headers(&h).as_deref(), Some("from-second"));

        let h = headers(&[
            ("cookie", "  _token = \"abc\" ; b=2"),
            ("cookie", "_token=later"),
        ]);
        assert_eq!(cookie_token(&h).as_deref(), Some("abc"));

        // An empty first `_token` is present, so `token_from_headers` does not fall back to a
        // later cookie; the middleware sees it and clears the session.
        let h = headers(&[("cookie", "_token=; _token=second")]);
        assert_eq!(cookie_token(&h).as_deref(), Some(""));
        assert_eq!(token_from_headers(&h), None);
    }

    #[test]
    fn sec_fetch_site_is_authoritative_when_present() {
        assert!(same_origin(&headers(&[("sec-fetch-site", "same-origin")])));
        assert!(same_origin(&headers(&[("sec-fetch-site", "none")])));
        assert!(!same_origin(&headers(&[("sec-fetch-site", "cross-site")])));
        assert!(!same_origin(&headers(&[("sec-fetch-site", "same-site")])));
    }

    #[test]
    fn origin_must_match_the_host() {
        assert!(same_origin(&headers(&[
            ("origin", "https://airflow.example.com"),
            ("host", "airflow.example.com"),
        ])));
        assert!(same_origin(&headers(&[
            ("origin", "http://localhost:8080"),
            ("host", "localhost:8080"),
        ])));
        assert!(!same_origin(&headers(&[
            ("origin", "https://evil.example.com"),
            ("host", "airflow.example.com"),
        ])));
        assert!(!same_origin(&headers(&[
            ("origin", "null"),
            ("host", "airflow.example.com"),
        ])));
        assert!(!same_origin(&headers(&[(
            "origin",
            "https://airflow.example.com"
        )])));
    }

    #[test]
    fn non_browser_requests_without_fetch_metadata_are_allowed() {
        assert!(same_origin(&headers(&[])));
    }
}
