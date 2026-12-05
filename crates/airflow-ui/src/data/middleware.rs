//! The JWT refresh middleware, ported from the reference.
//!
//! Source: `airflow-core/src/airflow/api_fastapi/auth/middlewares/refresh_token.py`.
//!
//! The reference middleware verifies the `_token` cookie on every request (except
//! `/api/v2/monitor/health`, `/api/v2/version` and `/static/`), resolves the user for
//! `request.state`, and re-issues the cookie **only when `refresh_user` returns a new user**
//! (`refresh_token.py:74-95,160-163`). The FAB auth manager does not override `refresh_user`
//! (`base_auth_manager.py:226-236`), so in this stack the middleware's observable effects are:
//! populate the principal, and clear an expired/invalid token cookie with `Max-Age=0`
//! (`refresh_token.py:97-145`).
//!
//! The same rules are applied here to the whole Dioxus router (SSR pages and server functions), so
//! a page render and its server functions see one verified principal. The cookie path is the
//! deployment root: a non-root `[api] base_url` keeps the React UI (ADR-117), so there is no
//! root-path cleanup cookie to emit.

use dioxus::server::axum::extract::Request;
use dioxus::server::axum::http::header;
use dioxus::server::axum::middleware::Next;
use dioxus::server::axum::response::Response;

use crate::data::auth::{CurrentUser, cookie_token};

/// Unauthenticated endpoints that never read the user (`refresh_token.py:43-45`), plus the Rust
/// health probe.
pub const UNAUTHENTICATED_PATHS: &[&str] = &[
    "/api/v2/monitor/health",
    "/api/v2/version",
    "/ui/api/health",
];

/// `skip_path_prefixes=(f"{_STATIC_URL_PATH}/",)` (`core_api/app.py:307-309`).
pub const SKIP_PREFIXES: &[&str] = &["/static/"];

/// `_token=; Max-Age=0` at the deployment root (`refresh_token.py:115-145`).
pub const CLEAR_TOKEN_COOKIE: &str =
    "_token=\"\"; expires=Thu, 01 Jan 1970 00:00:00 GMT; HttpOnly; Max-Age=0; Path=/; SameSite=lax";

fn is_skipped(path: &str) -> bool {
    UNAUTHENTICATED_PATHS.contains(&path)
        || SKIP_PREFIXES.iter().any(|prefix| path.starts_with(prefix))
}

/// Verifies the cookie, inserts [`CurrentUser`] and clears a bad token on the way out.
pub async fn refresh_jwt(mut request: Request, next: Next) -> Response {
    let path = request.uri().path().to_string();
    if is_skipped(&path) {
        return next.run(request).await;
    }

    let token = cookie_token(request.headers());
    let mut clear = false;
    if let Some(token) = token {
        match airflow_auth::verify(&token) {
            Ok(claims) => {
                let revoked = match claims.jti.as_deref() {
                    Some(jti) => airflow_db::revoked(jti).await.unwrap_or(true),
                    None => false,
                };
                if revoked {
                    clear = true;
                } else {
                    request.extensions_mut().insert(CurrentUser(claims));
                }
            }
            // `HTTPException` from the token validator: `new_token = ""` (`refresh_token.py:83-88`).
            Err(_) => clear = true,
        }
    }

    let mut response = next.run(request).await;
    if clear && !sets_token_cookie(&response) {
        response
            .headers_mut()
            .append(header::SET_COOKIE, CLEAR_TOKEN_COOKIE.parse().unwrap());
    }
    response
}

/// The route's own `_token` cookie wins, like `refresh_token.py:110-120`: appending ours after it
/// would override a login or logout response.
fn sets_token_cookie(response: &Response) -> bool {
    response
        .headers()
        .get_all(header::SET_COOKIE)
        .iter()
        .filter_map(|value| value.to_str().ok())
        .any(|value| value.trim_start().starts_with("_token="))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn health_version_and_static_are_skipped() {
        assert!(is_skipped("/api/v2/monitor/health"));
        assert!(is_skipped("/api/v2/version"));
        assert!(is_skipped("/ui/api/health"));
        assert!(is_skipped("/static/app.css"));
        assert!(!is_skipped("/home"));
        assert!(!is_skipped("/ui/api/pools"));
    }
}
