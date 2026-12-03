//! Bearer/cookie token check for the API routes this front door answers natively.
//!
//! The tokens are FAB's: `Authorization: Bearer <jwt>` or the `_token` cookie, HS512 signed with
//! `[api_auth] jwt_secret`. Verification lives in `airflow-auth`; this module only extracts.

use axum::extract::Request;
use axum::http::{StatusCode, header};
use axum::response::{IntoResponse, Response};

pub fn unauthorized() -> Response {
    (
        StatusCode::UNAUTHORIZED,
        [(header::CONTENT_TYPE, "application/json")],
        r#"{"detail":"Not authenticated"}"#,
    )
        .into_response()
}

pub fn token(req: &Request) -> Option<String> {
    if let Some(token) = req
        .headers()
        .get(header::AUTHORIZATION)
        .and_then(|value| value.to_str().ok())
        .and_then(|value| value.strip_prefix("Bearer "))
    {
        return Some(token.to_string());
    }
    let cookies = req.headers().get(header::COOKIE)?.to_str().ok()?;
    cookies
        .split(';')
        .filter_map(|cookie| cookie.trim().split_once('='))
        .find_map(|(name, value)| (name == "_token").then(|| value.to_string()))
}

/// `None` means the request may proceed.
pub fn require(req: &Request) -> Option<Response> {
    // Fail closed: no token is a rejection, never "allowed".
    let Some(token) = token(req) else {
        return Some(unauthorized());
    };
    match airflow_auth::verify(&token) {
        Ok(_) => None,
        Err(err) => {
            eprintln!("airflow: rejected token: {}", err.message());
            Some(unauthorized())
        }
    }
}

/// `requires_access_*` for the route: authentication first, then the FAB `(action, resource)`
/// permission of the token's user. Public routes skip both; a denied request is a 403
/// `{"detail":"Forbidden"}`, like the reference (`security.py` + `FabAuthManager`).
pub async fn authorize(
    route: &str,
    method: &str,
    user: Option<String>,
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
    let Some(user) = user else {
        return Some(forbidden());
    };
    let permissions = match airflow_fab::authorize::Permissions::load(&user).await {
        Ok(permissions) => permissions,
        Err(err) => {
            return Some(
                (
                    StatusCode::INTERNAL_SERVER_ERROR,
                    [(header::CONTENT_TYPE, "application/json")],
                    format!(r#"{{"detail":"{err}"}}"#),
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
            ..
        } => {
            let method = auth_method.unwrap_or(method);
            airflow_fab::authorize::authorize_dag(&permissions, method, dag_id.as_deref(), entity)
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

/// The verified claims of the request's Bearer token or `_token` cookie.
pub fn claims(req: &Request) -> Option<airflow_auth::Claims> {
    let token = token(req)?;
    airflow_auth::verify(&token).ok()
}

/// The verified token's `sub`, for endpoints that scope data to the caller.
pub fn user_id(req: &Request) -> Option<String> {
    let token = token(req)?;
    airflow_auth::verify(&token).ok()?.sub
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::body::Body;

    #[test]
    fn no_token_is_rejected() {
        let request = Request::builder().body(Body::empty()).expect("request");
        let response = require(&request).expect("must reject");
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
            .header(header::COOKIE, "a=1; _token=xyz; b=2")
            .body(Body::empty())
            .expect("request");
        assert_eq!(token(&request).as_deref(), Some("xyz"));
    }
}
