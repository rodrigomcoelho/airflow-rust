//! Bearer/cookie token check for the API routes this front door answers natively.
//!
//! The tokens are the auth manager's: `Authorization: Bearer <jwt>` or the `_token` cookie, HS512 signed with
//! `[api_auth] jwt_secret`. Signature and claim validation live in `airflow-auth`; this module
//! extracts the credential and rejects a `jti` recorded by a logout.

use axum::extract::Request;
use axum::http::{StatusCode, header};
use axum::response::{IntoResponse, Response};

use airflow_auth::{Claims, simple};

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
    let cookies = req.headers().get(header::COOKIE)?.to_str().ok()?;
    cookies
        .split(';')
        .filter_map(|cookie| cookie.trim().split_once('='))
        .find_map(|(name, value)| (name == "_token").then(|| value.to_string()))
        .filter(|token| !token.is_empty())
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
    let cookie = req
        .headers()
        .get(header::COOKIE)
        .and_then(|value| value.to_str().ok())
        .and_then(|cookies| {
            cookies
                .split(';')
                .filter_map(|cookie| cookie.trim().split_once('='))
                .find_map(|(name, value)| (name == "_token").then(|| value.to_string()))
        });
    let mut tokens = Vec::with_capacity(2);
    for token in [bearer, cookie].into_iter().flatten() {
        if !tokens.contains(&token) {
            tokens.push(token);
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

/// `POST /api/v2/auth/logout` and `/auth/logout`: persist the `jti` of every valid credential so
/// the token stops working everywhere before its `exp` (`auth/tokens.py:355-376`).
pub async fn revoke_tokens(tokens: Vec<String>) {
    for token in tokens {
        let Ok(claims) = airflow_auth::verify(&token) else {
            continue;
        };
        let Some(jti) = claims.jti.as_deref() else {
            continue;
        };
        let _ = airflow_db::revoke(jti, claims.exp).await;
    }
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
            method: auth_method,
            dag,
        } => {
            let method = auth_method.unwrap_or(method);
            let allowed = airflow_fab::authorize::authorize_dag(
                &permissions,
                method,
                dag_id.as_deref(),
                entity,
            );
            if allowed || !dag {
                allowed
            } else {
                // A team-restricted Simple caller passes the role check for a Dag that does not
                // exist (its team is unknown) and the route answers 404.
                airflow_fab::authorize::missing_dag_allowed(&permissions, method, dag_id.as_deref())
                    .await
                    .unwrap_or(false)
            }
        }
        _ => true,
    };
    (!allowed).then(forbidden)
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

/// Whether the caller can read every Dag: with the global `DAGs` read the reference's `readable_*`
/// filters are empty, so a native list answer is byte-identical. A caller with only per-Dag grants
/// must be proxied, because those routes filter (or per-Dag authorize) rows the port cannot.
pub async fn reads_all_dags(caller: Option<Claims>) -> bool {
    reads_everything(caller, None).await
}

/// Whether the caller's answer is the reference's unfiltered one: the global `DAGs` read empties the
/// `readable_*` filters, and `extra` names the view some of those filters additionally require for
/// rows that belong to no Dag (`All Import Errors`, `All Audit Logs`).
pub async fn reads_everything(caller: Option<Claims>, extra: Option<&str>) -> bool {
    let Some(caller) = caller else {
        return false;
    };
    airflow_fab::authorize::Permissions::for_claims(&caller)
        .await
        .map(|permissions| {
            permissions.has("can_read", "DAGs")
                && extra.is_none_or(|resource| permissions.has("can_read", resource))
        })
        .unwrap_or(false)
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
    }

    #[tokio::test]
    async fn unreadable_dag_scope_fails_closed() {
        assert!(!reads_all_dags(None).await);
        assert!(!reads_everything(None, Some("All Audit Logs")).await);
        let caller: Claims = serde_json::from_value(serde_json::json!({
            "sub": "not-a-user-id", "exp": 0, "iat": 0
        }))
        .expect("claims");
        assert!(!reads_all_dags(Some(caller.clone())).await);
        assert!(!reads_everything(Some(caller), Some("All Import Errors")).await);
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
