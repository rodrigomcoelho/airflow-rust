//! The JWT refresh middleware, ported from the reference.
//!
//! Source: `airflow-core/src/airflow/api_fastapi/auth/middlewares/refresh_token.py`.
//!
//! The reference middleware verifies the `_token` cookie on every request (except
//! `/api/v2/monitor/health`, `/api/v2/version` and `/static/`), resolves the user for
//! `request.state`, and re-issues the cookie **only when `refresh_user` returns a new user**
//! (`refresh_token.py:80-110,218-229`). The FAB and Simple auth managers do not override
//! `refresh_user` (`base_auth_manager.py:240-249`), so in this stack the middleware's observable
//! effects are: populate the principal, and clear an expired/invalid token cookie with `Max-Age=0`
//! (`refresh_token.py:99-102,155-214`). An unexpected error while resolving the user is logged and
//! leaves the request and its cookie untouched so a later request can refresh
//! (`refresh_token.py:93-102`).
//!
//! The same rules are applied here to the whole Dioxus router (SSR pages and server functions), so
//! a page render and its server functions see one verified principal.

use dioxus::server::axum::extract::Request;
use dioxus::server::axum::http::{HeaderValue, header};
use dioxus::server::axum::middleware::Next;
use dioxus::server::axum::response::Response;

use airflow_auth::Claims;

use crate::data::auth::{CurrentUser, cookie_token};

/// Unauthenticated endpoints that never read the user (`refresh_token.py:43-45`), plus the Rust
/// health probe.
pub const UNAUTHENTICATED_PATHS: &[&str] = &[
    "/api/v2/monitor/health",
    "/api/v2/version",
    "/ui/api/health",
];

/// `skip_path_prefixes=(f"{_STATIC_URL_PATH}/",)` (`core_api/app.py:307-309`).
pub const SKIP_PREFIXES: &[&str] = &["/static/", "/execution/"];

/// `set_cookie(max_age=0)` at the deployment root, which sets no `expires`, and below a base path
/// `delete_cookie` at `/`, where an older deployment may have left a token (`refresh_token.py:169-198`).
fn clear_token_cookies(base: &str) -> Vec<String> {
    let mut cookies = vec![format!(
        "_token=\"\"; HttpOnly; Max-Age=0; Path={base}/; SameSite=lax"
    )];
    if !base.is_empty() {
        cookies.push(
            "_token=\"\"; expires=Thu, 01 Jan 1970 00:00:00 GMT; HttpOnly; Max-Age=0; Path=/; \
             SameSite=lax"
                .to_string(),
        );
    }
    cookies
}

fn is_skipped(path: &str) -> bool {
    path == "/execution"
        || UNAUTHENTICATED_PATHS.contains(&path)
        || SKIP_PREFIXES.iter().any(|prefix| path.starts_with(prefix))
}

/// What verifying the request's `_token` cookie failed with.
enum Failure {
    Invalid,
    Unexpected { status: u16, detail: &'static str },
}

/// Only the reference's explicit auth rejections invalidate the session; any other failure is
/// transient and must leave the cookie untouched.
fn classify(result: Result<Claims, (u16, &'static str)>) -> Result<Claims, Failure> {
    match result {
        Ok(claims) => Ok(claims),
        // `AuthError::rejection()`'s expired 401/invalid 403 and `accept`'s invalid-token 403:
        // this codebase's equivalents of the reference's `HTTPException` arms
        // (`refresh_token.py:88-92`). A missing JWT secret is a 401 `Not authenticated`
        // configuration error, not an invalid session.
        Err((401, "Token Expired") | (403, _)) => Err(Failure::Invalid),
        Err((status, detail)) => Err(Failure::Unexpected { status, detail }),
    }
}

/// Verifies the cookie, inserts [`CurrentUser`] and clears a bad token on the way out.
pub async fn refresh_jwt(request: Request, next: Next) -> Response {
    let path = request.uri().path().to_string();
    if is_skipped(&path) {
        return next.run(request).await;
    }

    let (user, failure) = match cookie_token(request.headers()) {
        Some(token) => match classify(crate::data::auth::verified(&token).await) {
            Ok(claims) => (Some(claims), None),
            Err(failure) => (None, Some(failure)),
        },
        None => (None, None),
    };
    serve(request, next, user, failure, &path).await
}

async fn serve(
    mut request: Request,
    next: Next,
    user: Option<Claims>,
    failure: Option<Failure>,
    path: &str,
) -> Response {
    let mut clear = false;
    if let Some(claims) = user {
        request.extensions_mut().insert(CurrentUser(claims));
    }
    if let Some(failure) = failure {
        match failure {
            Failure::Invalid => clear = true,
            // Like the reference's `log.exception`, keep the failure visible without the token.
            Failure::Unexpected { status, detail } => eprintln!(
                "airflow: unexpected error refreshing JWT session for {path} ({status} {detail}); \
                 proceeding without refresh"
            ),
        }
    }

    let mut response = next.run(request).await;
    if clear {
        clear_session_cookies(&mut response, airflow_ui_api::base_path());
    }
    response
}

/// Prepends the middleware's clearing cookies before the route's own, so a route's cookie wins on
/// the same name and path (`refresh_token.py:113-131`). A route that sets `_token` itself suppresses
/// the base-path clear but keeps the stale root cleanup (`refresh_token.py:104-123`). Cookies
/// already present verbatim (the inner UI router applies this middleware too) are not duplicated.
fn clear_session_cookies(response: &mut Response, base: &str) {
    let route_cookies: Vec<HeaderValue> = response
        .headers()
        .get_all(header::SET_COOKIE)
        .iter()
        .cloned()
        .collect();
    let route_set_token = route_cookies
        .iter()
        .filter_map(|value| value.to_str().ok())
        .any(|value| value.starts_with("_token="));
    let mut cookies = clear_token_cookies(base);
    if route_set_token && !cookies.is_empty() {
        cookies.remove(0);
    }
    let missing: Vec<HeaderValue> = cookies
        .iter()
        .filter_map(|cookie| cookie.parse::<HeaderValue>().ok())
        .filter(|cookie| !route_cookies.contains(cookie))
        .collect();
    if missing.is_empty() {
        return;
    }
    response.headers_mut().remove(header::SET_COOKIE);
    for cookie in missing {
        response.headers_mut().append(header::SET_COOKIE, cookie);
    }
    for cookie in route_cookies {
        response.headers_mut().append(header::SET_COOKIE, cookie);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use dioxus::server::axum::Router;
    use dioxus::server::axum::body::Body;
    use dioxus::server::axum::http::StatusCode;
    use dioxus::server::axum::response::IntoResponse;
    use dioxus::server::axum::routing::get;
    use tower::ServiceExt;

    fn response_with_cookies(cookies: &[&str]) -> Response {
        let mut response = (StatusCode::OK, "ok").into_response();
        for cookie in cookies {
            response.headers_mut().append(
                header::SET_COOKIE,
                HeaderValue::from_str(cookie).expect("cookie"),
            );
        }
        response
    }

    fn cookies(response: &Response) -> Vec<String> {
        response
            .headers()
            .get_all(header::SET_COOKIE)
            .iter()
            .filter_map(|value| value.to_str().ok())
            .map(str::to_string)
            .collect()
    }

    #[test]
    fn a_bad_token_is_cleared_at_the_base_path_and_at_the_root() {
        assert_eq!(
            clear_token_cookies(""),
            ["_token=\"\"; HttpOnly; Max-Age=0; Path=/; SameSite=lax"]
        );
        let prefixed = clear_token_cookies("/airflow");
        assert_eq!(prefixed.len(), 2);
        assert!(prefixed[0].contains("Path=/airflow/;"));
        assert!(prefixed[1].contains("Path=/;"));
    }

    #[test]
    fn health_version_and_static_are_skipped() {
        assert!(is_skipped("/api/v2/monitor/health"));
        assert!(is_skipped("/api/v2/version"));
        assert!(is_skipped("/ui/api/health"));
        assert!(is_skipped("/static/app.css"));
        assert!(!is_skipped("/home"));
        assert!(!is_skipped("/ui/api/pools"));
        assert!(is_skipped("/execution/health"));
        assert!(is_skipped("/execution/task-instances/id/run"));
    }

    #[test]
    fn explicit_auth_rejections_invalidate_the_session_but_server_errors_do_not() {
        assert!(matches!(
            classify(Err((401, "Token Expired"))),
            Err(Failure::Invalid)
        ));
        assert!(matches!(
            classify(Err((403, "Invalid JWT token"))),
            Err(Failure::Invalid)
        ));
        assert!(matches!(
            classify(Err((500, "Internal Server Error"))),
            Err(Failure::Unexpected {
                status: 500,
                detail: "Internal Server Error"
            })
        ));
        // 401 `Not authenticated` is the missing-secret configuration error, not a bad session.
        assert!(matches!(
            classify(Err((401, "Not authenticated"))),
            Err(Failure::Unexpected {
                status: 401,
                detail: "Not authenticated"
            })
        ));
    }

    #[test]
    fn clearing_prepends_the_middleware_cookie_and_preserves_route_cookies() {
        let mut response = response_with_cookies(&["foo=1; Path=/", "bar=2; Path=/"]);
        clear_session_cookies(&mut response, "");
        assert_eq!(
            cookies(&response),
            [
                "_token=\"\"; HttpOnly; Max-Age=0; Path=/; SameSite=lax",
                "foo=1; Path=/",
                "bar=2; Path=/"
            ]
        );
    }

    #[test]
    fn a_route_token_wins_while_the_root_cleanup_stays_before_route_cookies() {
        let mut response =
            response_with_cookies(&["_token=issued; HttpOnly; Path=/airflow/", "foo=1; Path=/"]);
        clear_session_cookies(&mut response, "/airflow");
        assert_eq!(
            cookies(&response),
            [
                "_token=\"\"; expires=Thu, 01 Jan 1970 00:00:00 GMT; HttpOnly; Max-Age=0; Path=/; \
                 SameSite=lax",
                "_token=issued; HttpOnly; Path=/airflow/",
                "foo=1; Path=/"
            ]
        );

        let mut root = response_with_cookies(&["_token=issued; Path=/", "foo=1; Path=/"]);
        clear_session_cookies(&mut root, "");
        assert_eq!(cookies(&root), ["_token=issued; Path=/", "foo=1; Path=/"]);
    }

    #[test]
    fn a_base_path_clear_orders_its_cookies_before_route_cookies() {
        let mut response = response_with_cookies(&["foo=1; Path=/"]);
        clear_session_cookies(&mut response, "/airflow");
        assert_eq!(
            cookies(&response),
            [
                "_token=\"\"; HttpOnly; Max-Age=0; Path=/airflow/; SameSite=lax",
                "_token=\"\"; expires=Thu, 01 Jan 1970 00:00:00 GMT; HttpOnly; Max-Age=0; Path=/; \
                 SameSite=lax",
                "foo=1; Path=/"
            ]
        );
    }

    #[test]
    fn applying_the_clear_twice_does_not_duplicate_cookies() {
        for base in ["", "/airflow"] {
            let mut response = response_with_cookies(&["foo=1; Path=/"]);
            clear_session_cookies(&mut response, base);
            let first = cookies(&response);
            clear_session_cookies(&mut response, base);
            assert_eq!(cookies(&response), first, "{base}");
        }
    }

    async fn probe(request: Request) -> Response {
        let principal = request.extensions().get::<CurrentUser>().is_some();
        let mut response = (StatusCode::OK, format!("ok principal={principal}")).into_response();
        response.headers_mut().append(
            header::SET_COOKIE,
            HeaderValue::from_static("foo=1; Path=/"),
        );
        response.headers_mut().append(
            header::SET_COOKIE,
            HeaderValue::from_static("bar=2; Path=/"),
        );
        response
    }

    async fn transient(request: Request, next: Next) -> Response {
        let path = request.uri().path().to_string();
        serve(
            request,
            next,
            None,
            Some(Failure::Unexpected {
                status: 500,
                detail: "Internal Server Error",
            }),
            &path,
        )
        .await
    }

    fn app() -> Router {
        crate::data::auth::configure_test_jwt();
        Router::new()
            .route("/probe", get(probe))
            .layer(dioxus::server::axum::middleware::from_fn(refresh_jwt))
    }

    #[tokio::test]
    async fn an_invalid_cookie_is_cleared_before_the_route_extra_cookies() {
        let response = app()
            .oneshot(
                Request::builder()
                    .uri("/probe")
                    .header(header::COOKIE, "_token=not.a.jwt")
                    .body(Body::empty())
                    .expect("request"),
            )
            .await
            .expect("response");
        assert_eq!(response.status(), StatusCode::OK);
        assert_eq!(
            cookies(&response),
            [
                "_token=\"\"; HttpOnly; Max-Age=0; Path=/; SameSite=lax",
                "foo=1; Path=/",
                "bar=2; Path=/"
            ]
        );
        let body = dioxus::server::axum::body::to_bytes(response.into_body(), 1 << 20)
            .await
            .expect("body");
        assert!(String::from_utf8_lossy(&body).contains("ok principal=false"));
    }

    #[tokio::test]
    async fn a_transient_error_keeps_the_route_answer_and_cookies_untouched() {
        let transient_app = Router::new()
            .route("/probe", get(probe))
            .layer(dioxus::server::axum::middleware::from_fn(transient));
        let response = transient_app
            .oneshot(
                Request::builder()
                    .uri("/probe")
                    .header(header::COOKIE, "_token=valid")
                    .body(Body::empty())
                    .expect("request"),
            )
            .await
            .expect("response");
        assert_eq!(response.status(), StatusCode::OK);
        assert_eq!(cookies(&response), ["foo=1; Path=/", "bar=2; Path=/"]);
        let body = dioxus::server::axum::body::to_bytes(response.into_body(), 1 << 20)
            .await
            .expect("body");
        assert!(String::from_utf8_lossy(&body).contains("ok principal=false"));
    }
}
