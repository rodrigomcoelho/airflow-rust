//! Bearer/cookie token check for the API routes this front door answers natively.
//!
//! The tokens are the auth manager's: `Authorization: Bearer <jwt>` or the `_token` cookie, HS512 signed with
//! `[api_auth] jwt_secret`. Signature and claim validation live in `airflow-auth`; this module
//! extracts the credential and rejects a `jti` recorded by a logout.

use std::collections::HashSet;

use axum::extract::Request;
use axum::http::{StatusCode, header};
use axum::response::{IntoResponse, Response};

use airflow_auth::{Claims, simple};

const MAX_TOKENS_REVOKED_PER_LOGOUT: usize = 5;

fn rejected(status: u16, detail: &str) -> Response {
    (
        StatusCode::from_u16(status).unwrap_or(StatusCode::UNAUTHORIZED),
        [(header::CONTENT_TYPE, "application/json")],
        format!(r#"{{"detail":"{detail}"}}"#),
    )
        .into_response()
}

/// A token that is revoked or names no usable account (`base_auth_manager.py:157-174`).
pub fn invalid_token() -> Response {
    rejected(403, "Invalid JWT token")
}

pub fn token(req: &Request) -> Option<String> {
    let authorization = req.headers().get(header::AUTHORIZATION);
    // `SimpleAllAdminMiddleware` adds its header after the caller's, so it wins over the cookie only.
    if authorization.is_none() && simple::enabled() && simple::all_admins() {
        return crate::units::simple_auth::anonymous_admin_token();
    }
    if let Some(token) = authorization
        .and_then(|value| value.to_str().ok())
        .and_then(airflow_auth::bearer)
    {
        return Some(token.to_string());
    }
    token_cookies(req)
        .into_iter()
        .next()
        .filter(|token| !token.is_empty())
}

fn token_cookies(req: &Request) -> Vec<String> {
    airflow_auth::token_cookies(
        req.headers()
            .get_all(header::COOKIE)
            .iter()
            .filter_map(|value| value.to_str().ok()),
    )
}

/// Every distinct credential on the request, bearer first (`collect_request_tokens`): logout ends
/// both of them, not only the one authentication would have preferred.
pub fn tokens(req: &Request) -> Vec<String> {
    let bearer = req
        .headers()
        .get(header::AUTHORIZATION)
        .and_then(|value| value.to_str().ok())
        .and_then(airflow_auth::bearer)
        .map(str::to_string);
    let mut tokens = Vec::new();
    for token in bearer.into_iter().chain(token_cookies(req)) {
        if token.is_empty() || tokens.contains(&token) {
            continue;
        }
        tokens.push(token);
        if tokens.len() == MAX_TOKENS_REVOKED_PER_LOGOUT {
            break;
        }
    }
    tokens
}

/// `None` means the request may proceed.
pub async fn require(token: Option<String>) -> Option<Response> {
    claims(token).await.err()
}

/// The verified, non-revoked claims of the request's token, or the reference's refusal.
pub async fn claims(token: Option<String>) -> Result<airflow_auth::Claims, Response> {
    // Fail closed: no token is a rejection, never "allowed".
    let Some(token) = token else {
        return Err(rejected(401, "Not authenticated"));
    };
    let claims = airflow_auth::verify(&token).map_err(|err| {
        eprintln!("airflow: rejected token: {}", err.message());
        let (status, detail) = err.rejection();
        rejected(status, detail)
    })?;
    airflow_fab::accept(&claims)
        .await
        .map_err(|(status, detail)| rejected(status, detail))?;
    Ok(claims)
}

/// `GET /api/v2/auth/logout`: persist the `jti` of every valid credential so the token stops
/// working everywhere before its `exp` (`auth/tokens.py:355-376`). The mounted FAB
/// `/auth/logout` only clears `_token` and the Flask session, matching 3.4.1.
///
/// Returns how many revocations could not be recorded. Each one is logged and does not fail the
/// logout, as in `JWTValidator.revoke_token`: that token stays valid until it expires.
pub async fn revoke_tokens(tokens: Vec<String>) -> usize {
    let mut unrecorded = 0;
    for token in tokens {
        let Ok(claims) = airflow_auth::verify(&token) else {
            continue;
        };
        let Some(jti) = claims.jti.as_deref() else {
            continue;
        };
        if let Err(err) = airflow_db::revoke(jti, claims.exp).await {
            eprintln!(
                "airflow: failed to record the revocation of token {jti}; it remains valid until \
                 it expires: {err}"
            );
            unrecorded += 1;
        }
    }
    unrecorded
}

/// `requires_access_*` for the route: authentication first, then the `(action, resource)`
/// permission of the token's user. Public routes skip both; a denied request is a 403
/// `{"detail":"Forbidden"}`, like the reference (`security.py` + `FabAuthManager`).
pub async fn authorize(
    route: &str,
    method: &str,
    caller: Option<Claims>,
    params: &std::collections::HashMap<String, String>,
) -> Option<Response> {
    let need = crate::units::permissions::need(route);
    if matches!(
        need,
        crate::units::permissions::Need::Public | crate::units::permissions::Need::Auth
    ) {
        return None;
    }
    let resource = match need {
        crate::units::permissions::Need::Resource(resource) => Some(resource),
        _ => None,
    };
    // `requires_access_dag` maps the list wildcard `~` to no Dag (`security.py:213-215`).
    let dag_id = match need {
        crate::units::permissions::Need::Dag { dag: true, .. } => {
            let Some(dag_id) = params.get("dag_id").cloned() else {
                return Some(forbidden());
            };
            Some(dag_id).filter(|dag_id| dag_id != "~")
        }
        _ => None,
    };
    let Some(caller) = caller else {
        return Some(forbidden());
    };
    let permissions = match airflow_fab::authorize::Permissions::for_claims(&caller).await {
        Ok(permissions) => permissions,
        Err(err) => {
            return Some(
                (
                    StatusCode::INTERNAL_SERVER_ERROR,
                    [(header::CONTENT_TYPE, "application/json")],
                    crate::error::body(&err),
                )
                    .into_response(),
            );
        }
    };
    let allowed = match need {
        crate::units::permissions::Need::Resource(_) => permissions.has(
            airflow_fab::authorize::action(method),
            resource.unwrap_or_default(),
        ),
        crate::units::permissions::Need::Dag {
            entity,
            extra,
            method: auth_method,
            dag,
        } => {
            let method = auth_method.unwrap_or(method);
            if dag {
                // A team-restricted Simple caller passes the role check for a wildcard or missing
                // Dag (its team is unknown) and the route answers its own 404.
                dag_entities_or_missing(&permissions, method, dag_id.as_deref(), entity, extra)
                    .await
            } else {
                dag_entities_allowed(&permissions, method, dag_id.as_deref(), entity, extra)
            }
        }
        _ => true,
    };
    (!allowed).then(forbidden)
}

/// Every `requires_access_dag` dependency on a route must pass for the same Dag.
fn dag_entities_allowed(
    permissions: &airflow_fab::authorize::Permissions,
    method: &str,
    dag_id: Option<&str>,
    entity: airflow_fab::authorize::Entity,
    extra: &[airflow_fab::authorize::Entity],
) -> bool {
    std::iter::once(entity)
        .chain(extra.iter().copied())
        .all(|entity| airflow_fab::authorize::authorize_dag(permissions, method, dag_id, entity))
}

/// [`dag_entities_allowed`] plus the missing/wildcard Dag role check once after all entities fail.
async fn dag_entities_or_missing(
    permissions: &airflow_fab::authorize::Permissions,
    method: &str,
    dag_id: Option<&str>,
    entity: airflow_fab::authorize::Entity,
    extra: &[airflow_fab::authorize::Entity],
) -> bool {
    if dag_entities_allowed(permissions, method, dag_id, entity, extra) {
        return true;
    }
    // Only a team-restricted Simple caller can pass this role check; its roles grant both HITL
    // entities at the same minimum, so the entity checks cannot be what failed.
    match dag_id {
        None => airflow_fab::authorize::no_dag_allowed(permissions, method),
        Some(dag_id) => {
            airflow_fab::authorize::missing_dag_allowed(permissions, method, Some(dag_id))
                .await
                .unwrap_or(false)
        }
    }
}

fn forbidden() -> Response {
    (
        StatusCode::FORBIDDEN,
        [(header::CONTENT_TYPE, "application/json")],
        r#"{"detail":"Forbidden"}"#,
    )
        .into_response()
}

/// The verified token's claims, for the permission checks.
pub fn caller(req: &Request) -> Option<Claims> {
    airflow_auth::verify(&token(req)?).ok()
}

/// The verified token's `sub`, for endpoints that scope data to the caller.
pub fn user_id(req: &Request) -> Option<String> {
    caller(req)?.sub
}

/// Whether the deployment's auth manager is one whose permissions are ported natively: Simple
/// and FAB. Any other manager keeps the proxy because its authorization model is unknown. An
/// unset option is 3.4.1's default, `SimpleAuthManager`.
pub fn native_auth_manager() -> bool {
    #[cfg(test)]
    if let Some(value) = TEST_NATIVE_AUTH_MANAGER.with(std::cell::Cell::get) {
        return value;
    }
    native_auth_manager_name(airflow_config::get("core", "auth_manager").as_deref())
}

fn native_auth_manager_name(manager: Option<&str>) -> bool {
    manager.is_none_or(|value| {
        value.trim()
            == "airflow.api_fastapi.auth.managers.simple.simple_auth_manager.SimpleAuthManager"
            || is_fab(Some(value))
    })
}

fn is_fab(manager: Option<&str>) -> bool {
    manager.is_some_and(|value| {
        value.trim() == "airflow.providers.fab.auth_manager.fab_auth_manager.FabAuthManager"
    })
}

#[cfg(test)]
thread_local! {
    static TEST_NATIVE_AUTH_MANAGER: std::cell::Cell<Option<bool>> =
        const { std::cell::Cell::new(None) };
}

#[cfg(test)]
pub(crate) fn set_native_auth_manager_for_test(value: Option<bool>) {
    TEST_NATIVE_AUTH_MANAGER.with(|slot| slot.set(value));
}

fn readable_scope(
    result: Result<airflow_fab::authorize::Permissions, String>,
) -> Result<Option<HashSet<String>>, Response> {
    result
        .map(|permissions| permissions.readable_dags())
        .map_err(|err| {
            (
                StatusCode::INTERNAL_SERVER_ERROR,
                [(header::CONTENT_TYPE, "application/json")],
                crate::error::body(&err),
            )
                .into_response()
        })
}

/// The caller's readable Dag ids (`ReadableDagsFilterDep`): `None` is the global `DAGs` read,
/// while `Some(empty)` matches no Dag. A missing caller is refused and a permission lookup error
/// answers 5xx, never the unfiltered view.
pub async fn readable_dags(caller: Option<Claims>) -> Result<Option<HashSet<String>>, Response> {
    let Some(caller) = caller else {
        return Err((
            StatusCode::FORBIDDEN,
            [(header::CONTENT_TYPE, "application/json")],
            r#"{"detail":"Forbidden"}"#,
        )
            .into_response());
    };
    readable_scope(airflow_fab::authorize::Permissions::for_claims(&caller).await)
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::body::Body;

    #[tokio::test]
    async fn no_token_is_rejected() {
        let request = Request::builder().body(Body::empty()).expect("request");
        let response = require(token(&request)).await.expect("must reject");
        assert_eq!(response.status(), StatusCode::UNAUTHORIZED);
    }

    #[tokio::test]
    async fn a_revocation_that_cannot_be_recorded_is_reported() {
        // No database here. The secret only has to verify the token minted with it.
        unsafe { std::env::set_var("AIRFLOW__API_AUTH__JWT_SECRET", "k".repeat(64)) };
        let now = chrono::Utc::now().timestamp();
        let token = airflow_auth::login_token("1", 0, now).expect("token");
        assert!(airflow_auth::verify(&token).is_ok());
        assert_eq!(revoke_tokens(vec![token]).await, 1);
    }

    #[test]
    fn hitl_reads_require_every_entity_and_the_dag() {
        use crate::units::permissions::{Need, need};
        use airflow_fab::authorize::{Entity, Permissions};

        let route = "GET /api/v2/dags/{dag_id}/dagRuns/{dag_run_id}/taskInstances/{task_id}/{map_index}/hitlDetails";
        let Need::Dag { entity, extra, .. } = need(route) else {
            panic!("expected a Dag need");
        };
        assert_eq!(entity, Entity::HitlDetail);
        assert_eq!(extra, &[Entity::TaskInstance]);

        let grants = [
            ("can_read", "DAG:a"),
            ("can_read", "HITL Detail"),
            ("can_read", "DAG Runs"),
            ("can_read", "Task Instances"),
        ];
        let allowed = |items: &[(&str, &str)]| {
            let permissions: Permissions = items.iter().copied().collect();
            dag_entities_allowed(&permissions, "GET", Some("a"), entity, extra)
        };
        assert!(allowed(&grants));
        for missing in [
            ("can_read", "DAG:a"),
            ("can_read", "HITL Detail"),
            ("can_read", "DAG Runs"),
            ("can_read", "Task Instances"),
        ] {
            let remaining: Vec<_> = grants
                .iter()
                .copied()
                .filter(|grant| *grant != missing)
                .collect();
            assert!(!allowed(&remaining), "missing {missing:?}");
        }
        // The list wildcard (`~`) maps to no Dag: any readable Dag plus both entities passes.
        let permissions: Permissions = grants.iter().copied().collect();
        assert!(dag_entities_allowed(
            &permissions,
            "GET",
            None,
            entity,
            extra
        ));
        let no_entity: Vec<_> = grants
            .iter()
            .copied()
            .filter(|grant| grant.1 != "HITL Detail")
            .collect();
        let permissions: Permissions = no_entity.into_iter().collect();
        assert!(!dag_entities_allowed(
            &permissions,
            "GET",
            Some("a"),
            entity,
            extra
        ));
    }

    #[test]
    fn token_comes_from_bearer_or_cookie() {
        let request = Request::builder()
            .header(header::AUTHORIZATION, "Bearer abc")
            .body(Body::empty())
            .expect("request");
        assert_eq!(token(&request).as_deref(), Some("abc"));

        let request = Request::builder()
            .header(header::AUTHORIZATION, "Bearer ")
            .header(header::COOKIE, "_token=")
            .body(Body::empty())
            .expect("request");
        assert_eq!(token(&request), None);

        let request = Request::builder()
            .header(header::COOKIE, "a=1; _token=xyz; b=2")
            .body(Body::empty())
            .expect("request");
        assert_eq!(token(&request).as_deref(), Some("xyz"));

        // A browser sends the most specific cookie path first, across one or several Cookie
        // headers; the first `_token` wins, and an empty first one does not fall back.
        let request = Request::builder()
            .header(header::COOKIE, "_token=first; _token=second")
            .body(Body::empty())
            .expect("request");
        assert_eq!(token(&request).as_deref(), Some("first"));

        let request = Request::builder()
            .header(header::COOKIE, "a=1")
            .header(header::COOKIE, "_token=from-second")
            .body(Body::empty())
            .expect("request");
        assert_eq!(token(&request).as_deref(), Some("from-second"));

        let request = Request::builder()
            .header(header::COOKIE, "  _token = \"abc\" ; b=2")
            .body(Body::empty())
            .expect("request");
        assert_eq!(token(&request).as_deref(), Some("abc"));

        let request = Request::builder()
            .header(header::COOKIE, "_token=; _token=second")
            .body(Body::empty())
            .expect("request");
        assert_eq!(token(&request), None);

        let request = Request::builder()
            .header(header::COOKIE, "_token; _token=second")
            .body(Body::empty())
            .expect("request");
        assert_eq!(token(&request).as_deref(), Some("second"));
    }

    #[test]
    fn logout_sees_both_credentials() {
        let request = Request::builder()
            .header(header::AUTHORIZATION, "Bearer abc")
            .header(header::COOKIE, "_token=xyz")
            .body(Body::empty())
            .expect("request");
        assert_eq!(tokens(&request), ["abc", "xyz"]);

        let request = Request::builder()
            .header(header::AUTHORIZATION, "Bearer abc")
            .header(header::COOKIE, "_token=abc")
            .body(Body::empty())
            .expect("request");
        assert_eq!(tokens(&request), ["abc"]);

        // Every `_token` in every Cookie header is revoked, bearer first and deduplicated,
        // capped at five credentials per logout.
        let request = Request::builder()
            .header(header::AUTHORIZATION, "Bearer b")
            .header(header::COOKIE, "_token=a; _token=b; _token=c")
            .header(header::COOKIE, "_token=d; _token=e; _token=f; _token=g")
            .body(Body::empty())
            .expect("request");
        assert_eq!(tokens(&request), ["b", "a", "c", "d", "e"]);

        let request = Request::builder()
            .header(header::COOKIE, "_token=1; _token=2; _token=3")
            .header(header::COOKIE, "_token=4; _token=5; _token=6")
            .body(Body::empty())
            .expect("request");
        assert_eq!(tokens(&request), ["1", "2", "3", "4", "5"]);
    }

    #[test]
    fn auth_manager_is_native_only_for_simple_and_fab() {
        assert!(is_fab(Some(
            "airflow.providers.fab.auth_manager.fab_auth_manager.FabAuthManager"
        )));
        assert!(is_fab(Some(
            " airflow.providers.fab.auth_manager.fab_auth_manager.FabAuthManager "
        )));
        assert!(!is_fab(Some(
            "airflow.api_fastapi.auth.managers.simple.simple_auth_manager.SimpleAuthManager"
        )));
        assert!(!is_fab(Some("example.CustomAuthManager")));
        assert!(!is_fab(None));
        assert!(native_auth_manager_name(Some(
            "airflow.api_fastapi.auth.managers.simple.simple_auth_manager.SimpleAuthManager"
        )));
        assert!(native_auth_manager_name(Some(
            "airflow.providers.fab.auth_manager.fab_auth_manager.FabAuthManager"
        )));
        assert!(!native_auth_manager_name(Some("example.CustomAuthManager")));
        // A subclass of either manager is a custom manager.
        assert!(!native_auth_manager_name(Some(
            "example.DenyingSimpleAuthManager"
        )));
        // Unset is the 3.4.1 default, SimpleAuthManager.
        assert!(native_auth_manager_name(None));
    }

    #[tokio::test]
    async fn empty_readable_scope_stays_some_empty_and_permission_error_is_5xx() {
        use airflow_fab::authorize::Permissions;

        let empty = readable_scope(Ok(Permissions::default())).expect("ok");
        assert_eq!(empty, Some(HashSet::new()));
        let global =
            readable_scope(Ok(Permissions::from_iter([("can_read", "DAGs")]))).expect("ok");
        assert_eq!(global, None);

        let response = readable_scope(Err("database unavailable".to_string()))
            .expect_err("permission error must deny");
        assert_eq!(response.status(), StatusCode::INTERNAL_SERVER_ERROR);
        let body = axum::body::to_bytes(response.into_body(), 1 << 20)
            .await
            .expect("body");
        let body = String::from_utf8_lossy(&body);
        assert!(body.contains("Internal Server Error"), "{body}");
        assert!(!body.contains("dag_id"), "{body}");
    }
}

#[cfg(test)]
mod send_probe {
    use super::*;
    use axum::body::Body;

    #[test]
    fn require_future_is_send() {
        fn is_send<T: Send>(_: T) {}
        let request = Request::builder().body(Body::empty()).expect("request");
        is_send(require(token(&request)));
    }
}
