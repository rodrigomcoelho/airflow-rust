//! Server-side integration: the axum router the front door calls and the server functions.
//!
//! The router is intentionally not mounted with `nest`/`merge`: the front door keeps its own
//! fallback and calls this router with `oneshot` only for an owned path or a registered server
//! function. That preserves React for every URL the Dioxus UI does not own yet. See
//! `docs/research/ui-dioxus-fullstack.md` sections 2 and 9.
use std::path::PathBuf;

use dioxus::prelude::*;
use dioxus::server::axum;
use dioxus::server::axum::body::{Body, Bytes};
use dioxus::server::axum::extract::{Path, RawQuery};
use dioxus::server::axum::http::{HeaderMap, StatusCode, header};
use dioxus::server::axum::response::{IntoResponse, Response};
use dioxus::server::{DioxusRouterExt, ServeConfig};

use crate::App;

/// The NDJSON route for the grid TI summaries (`routes/ui/grid.py:520-624`).
///
/// It stays a raw axum route instead of a server function because the reference UI reads one
/// JSON object per line and paints columns as they arrive (MAP open question 7). The endpoint
/// lives under the `/ui/api/` BFF namespace of ADR-116; the React fallback keeps `/ui/grid/...`.
pub const GRID_TI_SUMMARIES_PATH: &str = "/ui/api/grid/ti_summaries/{dag_id}";

/// The Dioxus router: server functions and the SSR/hydration render handler, with no static
/// assets. The front door serves [`assets_dir`] itself under `/static/rust-ui/`.
///
/// The JWT refresh middleware is applied to the whole inner router, so the SSR render and the
/// server functions see the same verified principal and an expired cookie is cleared on either.
pub fn router() -> axum::Router {
    axum::Router::new()
        .route(
            GRID_TI_SUMMARIES_PATH,
            axum::routing::get(grid_ti_summaries),
        )
        .serve_api_application(ServeConfig::new(), App)
        .layer(axum::middleware::from_fn(
            crate::data::middleware::refresh_jwt,
        ))
}

/// The directory `dx build` wrote: `DIOXUS_PUBLIC_PATH` in the image, otherwise the
/// `public` directory next to the running binary (Dioxus's own default).
pub fn assets_dir() -> Option<PathBuf> {
    if let Ok(path) = std::env::var("DIOXUS_PUBLIC_PATH") {
        let path = PathBuf::from(path);
        return path.is_dir().then_some(path);
    }
    let public = std::env::current_exe().ok()?.parent()?.join("public");
    public.is_dir().then_some(public)
}

/// Whether `method path` is a registered server function or one of the raw UI routes that live
/// in the same `/ui/api/` namespace. The dispatcher uses this instead of forwarding every
/// `/ui/api/*` request: the SSR fallback would otherwise answer an unknown server-function path
/// with the app shell and a 200.
///
/// The path is the registered Axum pattern: a literal, a `{param}` segment, or a `{*rest}`
/// catch-all. `ServerFunction::path()` returns the pattern, so a request with a path parameter
/// must be matched segment-wise instead of by string equality.
pub fn is_server_fn(method: &axum::http::Method, path: &str) -> bool {
    if method == axum::http::Method::GET && path_matches(GRID_TI_SUMMARIES_PATH, path) {
        return true;
    }
    dioxus::server::ServerFunction::collect()
        .iter()
        .any(|function| function.method() == *method && path_matches(function.path(), path))
}

fn path_matches(pattern: &str, path: &str) -> bool {
    let mut pattern = pattern.split('/');
    let mut path = path.split('/');
    loop {
        match (pattern.next(), path.next()) {
            (None, None) => return true,
            (Some(segment), Some(rest)) if segment.starts_with("{*") => {
                // Axum catch-alls require at least one segment; the remainder is consumed.
                return !rest.is_empty();
            }
            (Some(segment), Some(rest)) if segment.starts_with('{') && segment.ends_with('}') => {
                if rest.is_empty() {
                    return false;
                }
            }
            (Some(segment), Some(rest)) if segment == rest => {}
            _ => return false,
        }
    }
}

/// A FastAPI-shaped `{"detail": ...}` error for the raw grid route.
fn grid_error(status: StatusCode, detail: &str) -> Response {
    let detail = serde_json::to_string(detail).unwrap_or_else(|_| "\"\"".to_string());
    (
        status,
        [(header::CONTENT_TYPE, "application/json")],
        format!(r#"{{"detail":{detail}}}"#),
    )
        .into_response()
}

/// The permission the reference UI API applies to this read: the task instance and run reads of the
/// Dag. The raw route does not go through `FullstackContext`,
/// so it verifies the same cookie/Bearer token directly.
async fn authorize_grid_reader(headers: &HeaderMap, dag_id: &str) -> Result<(), Response> {
    use airflow_fab::authorize::{Entity, authorize_dag};

    let unauthorized = || grid_error(StatusCode::UNAUTHORIZED, "Not authenticated");
    let Some(token) = crate::data::auth::token_from_headers(headers) else {
        return Err(unauthorized());
    };
    let claims = crate::data::auth::verified(&token)
        .await
        .map_err(|(status, detail)| {
            grid_error(
                StatusCode::from_u16(status).unwrap_or(StatusCode::UNAUTHORIZED),
                detail,
            )
        })?;
    let permissions = crate::data::auth::permissions_of(&claims)
        .await
        .map_err(|_| grid_error(StatusCode::INTERNAL_SERVER_ERROR, "Internal Server Error"))?;
    // `requires_access_dag` for the task instances and the runs (`routes/ui/grid.py`).
    if ![Entity::TaskInstance, Entity::Run]
        .into_iter()
        .all(|entity| authorize_dag(&permissions, "GET", Some(dag_id), entity))
        && !airflow_fab::authorize::missing_dag_allowed(&permissions, "GET", Some(dag_id))
            .await
            .unwrap_or(false)
    {
        return Err(grid_error(StatusCode::FORBIDDEN, "Forbidden"));
    }
    Ok(())
}

/// `GET /ui/api/grid/ti_summaries/{dag_id}?run_ids=...`: one `GridTISummaries` JSON object per
/// run, newline-terminated, in the requested order (`useGridTISummaries.ts:88-118`).
async fn grid_ti_summaries(
    headers: HeaderMap,
    Path(dag_id): Path<String>,
    RawQuery(query): RawQuery,
) -> Response {
    if let Err(response) = authorize_grid_reader(&headers, &dag_id).await {
        return response;
    }
    let pairs: Vec<(String, String)> =
        form_urlencoded::parse(query.as_deref().unwrap_or_default().as_bytes())
            .map(|(key, value)| (key.into_owned(), value.into_owned()))
            .collect();
    let run_ids: Vec<String> = pairs
        .iter()
        .filter(|(key, _)| key == "run_ids")
        .map(|(_, value)| value.clone())
        .collect();
    let filters = match airflow_api_core::ui::grid::TiSummaryFilters::parse_pairs(pairs) {
        Ok(filters) => filters,
        Err(error) => {
            let status = StatusCode::from_u16(error.status()).unwrap_or(StatusCode::BAD_REQUEST);
            return (
                status,
                [(header::CONTENT_TYPE, "application/json")],
                error.body(),
            )
                .into_response();
        }
    };
    let Some(pool) = airflow_db::pool().await else {
        return grid_error(StatusCode::INTERNAL_SERVER_ERROR, "Internal Server Error");
    };
    let (sender, receiver) = tokio::sync::mpsc::channel::<Bytes>(4);
    tokio::spawn(async move {
        for run_id in run_ids {
            match airflow_api_core::ui::grid::grid_ti_summaries_for_run_filtered(
                pool, &dag_id, &run_id, &filters,
            )
            .await
            {
                Ok(Some(summary)) => {
                    if sender
                        .send(Bytes::from(summary.to_ndjson_line()))
                        .await
                        .is_err()
                    {
                        break;
                    }
                }
                Ok(None) => {}
                // The response is already 200; a failing run ends the stream like the reference
                // reader's rejected fetch, leaving the columns received so far on screen.
                Err(_) => break,
            }
        }
    });
    let mut response = Response::new(Body::from_stream(NdjsonStream(receiver)));
    response.headers_mut().insert(
        header::CONTENT_TYPE,
        "application/x-ndjson".parse().expect("static header value"),
    );
    response.headers_mut().insert(
        header::CACHE_CONTROL,
        "no-store".parse().expect("static header value"),
    );
    response.headers_mut().insert(
        header::VARY,
        "Accept-Encoding".parse().expect("static header value"),
    );
    response
}

/// The body half of the NDJSON stream; the spawned task writes one line per run.
struct NdjsonStream(tokio::sync::mpsc::Receiver<Bytes>);

impl futures_core::Stream for NdjsonStream {
    type Item = Result<Bytes, std::convert::Infallible>;

    fn poll_next(
        self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Option<Self::Item>> {
        self.get_mut().0.poll_recv(cx).map(|line| line.map(Ok))
    }
}

/// The server-function namespace smoke endpoint. It proves the `/ui/api/` mount without data.
/// It is on the refresh middleware's skip list, like `/api/v2/version`.
#[get("/ui/api/health")]
pub async fn health() -> Result<String> {
    Ok("ok".to_string())
}

/// The SSR probe shared by the page test modules.
#[cfg(test)]
pub(crate) mod test_ssr {
    use super::*;

    use axum::body::Body;
    use axum::http::{Request, StatusCode, header};
    use tower::ServiceExt;

    pub(crate) async fn get(path: &str) -> (StatusCode, String, String) {
        let response = router()
            .oneshot(Request::builder().uri(path).body(Body::empty()).unwrap())
            .await
            .expect("render");
        let status = response.status();
        let content_type = response
            .headers()
            .get(header::CONTENT_TYPE)
            .and_then(|value| value.to_str().ok())
            .unwrap_or_default()
            .to_string();
        let bytes = axum::body::to_bytes(response.into_body(), 2 << 20)
            .await
            .expect("body");
        (
            status,
            content_type,
            String::from_utf8_lossy(&bytes).into_owned(),
        )
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::{SystemTime, UNIX_EPOCH};

    use axum::body::Body;
    use axum::http::{Request, StatusCode, header};
    use serde::Serialize;
    use tower::ServiceExt;

    use crate::server::test_ssr::get;

    #[tokio::test]
    async fn ssr_renders_a_placeholder_for_unported_routes() {
        for (path, title) in [("/settings", "Settings")] {
            let (status, content_type, body) = get(path).await;
            assert_eq!(status, StatusCode::OK, "{path}");
            assert!(
                content_type.starts_with("text/html"),
                "{path}: {content_type}"
            );
            assert!(body.contains(title), "{path} must render {title:?}: {body}");
        }
    }

    #[tokio::test]
    async fn unknown_server_functions_are_not_registered() {
        assert!(is_server_fn(&axum::http::Method::GET, "/ui/api/health"));
        assert!(!is_server_fn(&axum::http::Method::GET, "/ui/api/nope"));
        assert!(!is_server_fn(&axum::http::Method::POST, "/ui/api/health"));
        // The raw NDJSON route shares the namespace but is GET-only.
        assert!(is_server_fn(
            &axum::http::Method::GET,
            "/ui/api/grid/ti_summaries/canary"
        ));
        assert!(!is_server_fn(
            &axum::http::Method::POST,
            "/ui/api/grid/ti_summaries/canary"
        ));
    }

    #[tokio::test]
    async fn grid_ti_summaries_answers_401_without_a_principal() {
        let (status, content_type, body) =
            get("/ui/api/grid/ti_summaries/canary?run_ids=manual__1").await;
        assert_eq!(status, StatusCode::UNAUTHORIZED);
        assert!(content_type.starts_with("application/json"));
        assert!(body.contains("Not authenticated"), "{body}");
    }

    #[test]
    fn the_path_matcher_understands_parameters_and_catch_alls() {
        assert!(path_matches("/ui/api/pools", "/ui/api/pools"));
        assert!(path_matches(
            "/ui/api/pools/{pool_name}",
            "/ui/api/pools/default_pool"
        ));
        assert!(path_matches(
            "/ui/api/variables/{*variable_key}",
            "/ui/api/variables/team/key"
        ));
        assert!(!path_matches("/ui/api/pools/{pool_name}", "/ui/api/pools"));
        assert!(!path_matches(
            "/ui/api/pools/{pool_name}",
            "/ui/api/pools/a/b"
        ));
    }

    async fn response_with_cookie(path: &str, cookie: Option<&str>) -> axum::response::Response {
        let mut request = Request::builder().uri(path);
        if let Some(cookie) = cookie {
            request = request.header(header::COOKIE, cookie);
        }
        router()
            .oneshot(request.body(Body::empty()).unwrap())
            .await
            .expect("render")
    }

    fn set_cookies(response: &axum::response::Response) -> Vec<String> {
        response
            .headers()
            .get_all(header::SET_COOKIE)
            .iter()
            .filter_map(|value| value.to_str().ok())
            .map(str::to_string)
            .collect()
    }

    #[tokio::test]
    async fn an_invalid_token_cookie_is_cleared_on_a_page() {
        let response = response_with_cookie("/home", Some("_token=not.a.jwt")).await;
        assert_eq!(response.status(), StatusCode::OK);
        let cookies = set_cookies(&response);
        assert!(
            cookies
                .iter()
                .any(|cookie| cookie.starts_with("_token=") && cookie.contains("Max-Age=0")),
            "expected a clearing cookie, got {cookies:?}"
        );
    }

    #[tokio::test]
    async fn a_request_without_a_token_sets_no_cookie() {
        // The shell may set its own preference cookies (ADR-119); only the token cookie matters here.
        let token_cookies = |response: &axum::response::Response| {
            set_cookies(response)
                .into_iter()
                .filter(|cookie| cookie.starts_with("_token="))
                .collect::<Vec<_>>()
        };
        let response = response_with_cookie("/home", None).await;
        assert!(token_cookies(&response).is_empty());
        let response = response_with_cookie("/home", Some("other=1")).await;
        assert!(token_cookies(&response).is_empty());
    }

    #[component]
    fn PrincipalProbe() -> Element {
        let found = dioxus::fullstack::FullstackContext::current()
            .and_then(|context| context.extension::<crate::data::auth::CurrentUser>())
            .is_some();
        rsx! {
            div { "principal={found}" }
        }
    }

    /// A signed `_token`, so the middleware does not need the database unless a `jti` is set.
    fn signed_token(exp_offset: i64, role: Option<&str>, jti: Option<&str>) -> String {
        crate::data::auth::configure_test_jwt();
        #[derive(Serialize)]
        struct Claims {
            sub: String,
            exp: i64,
            iat: i64,
            nbf: i64,
            aud: String,
            #[serde(skip_serializing_if = "Option::is_none")]
            role: Option<String>,
            #[serde(skip_serializing_if = "Option::is_none")]
            jti: Option<String>,
        }
        let now = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .expect("clock")
            .as_secs() as i64;
        let header = jsonwebtoken::Header::new(jsonwebtoken::Algorithm::HS512);
        let claims = Claims {
            sub: "1".into(),
            exp: now + exp_offset,
            iat: now,
            nbf: now,
            aud: "apache-airflow".into(),
            role: role.map(str::to_string),
            jti: jti.map(str::to_string),
        };
        jsonwebtoken::encode(
            &header,
            &claims,
            &jsonwebtoken::EncodingKey::from_secret(b"ui-data-test-secret").expect("key"),
        )
        .expect("token")
    }

    /// A valid token without a role: not a Simple user, so the middleware clears it.
    fn valid_token() -> String {
        signed_token(600, None, None)
    }

    fn valid_simple_token() -> String {
        signed_token(600, Some("ADMIN"), None)
    }

    fn expired_token() -> String {
        signed_token(-60, Some("ADMIN"), None)
    }

    #[tokio::test]
    async fn a_signed_token_without_a_user_is_not_a_principal() {
        // A signature is not enough: the auth manager must rebuild a user from the token. The
        // test configuration's default is the Simple manager, and this token has no role.
        let token = valid_token();
        let response = axum::Router::new()
            .serve_api_application(ServeConfig::new(), PrincipalProbe)
            .layer(axum::middleware::from_fn(
                crate::data::middleware::refresh_jwt,
            ))
            .oneshot(
                Request::builder()
                    .uri("/")
                    .header(header::COOKIE, format!("_token={token}"))
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .expect("render");
        assert_eq!(response.status(), StatusCode::OK);
        assert!(
            set_cookies(&response)
                .iter()
                .any(|cookie| cookie.starts_with("_token=") && cookie.contains("Max-Age=0")),
            "the cookie is cleared"
        );
        let bytes = axum::body::to_bytes(response.into_body(), 2 << 20)
            .await
            .expect("body");
        let body = String::from_utf8_lossy(&bytes);
        assert!(body.contains("principal=false"), "{body}");
    }

    #[tokio::test]
    async fn a_valid_cookie_injects_the_principal_without_setting_a_cookie() {
        let token = valid_simple_token();
        let response = axum::Router::new()
            .serve_api_application(ServeConfig::new(), PrincipalProbe)
            .layer(axum::middleware::from_fn(
                crate::data::middleware::refresh_jwt,
            ))
            .oneshot(
                Request::builder()
                    .uri("/")
                    .header(header::COOKIE, format!("_token={token}"))
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .expect("render");
        assert_eq!(response.status(), StatusCode::OK);
        let token_cookies: Vec<String> = set_cookies(&response)
            .into_iter()
            .filter(|cookie| cookie.starts_with("_token="))
            .collect();
        assert!(token_cookies.is_empty(), "{token_cookies:?}");
        let bytes = axum::body::to_bytes(response.into_body(), 2 << 20)
            .await
            .expect("body");
        let body = String::from_utf8_lossy(&bytes);
        assert!(body.contains("principal=true"), "{body}");
    }

    #[tokio::test]
    async fn a_transient_revoked_lookup_error_leaves_the_cookie_and_principal_alone() {
        // Port 1 refuses immediately, so the revocation lookup fails like a dropped DB connection.
        unsafe {
            std::env::set_var(
                "AIRFLOW__DATABASE__SQL_ALCHEMY_CONN",
                "postgres://airflow:airflow@127.0.0.1:1/airflow",
            );
        }
        let token = signed_token(600, Some("ADMIN"), Some("transient-revoked-lookup"));
        let response = axum::Router::new()
            .serve_api_application(ServeConfig::new(), PrincipalProbe)
            .layer(axum::middleware::from_fn(
                crate::data::middleware::refresh_jwt,
            ))
            .oneshot(
                Request::builder()
                    .uri("/")
                    .header(header::COOKIE, format!("_token={token}"))
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .expect("render");
        assert_eq!(response.status(), StatusCode::OK);
        let token_cookies: Vec<String> = set_cookies(&response)
            .into_iter()
            .filter(|cookie| cookie.starts_with("_token="))
            .collect();
        assert!(token_cookies.is_empty(), "{token_cookies:?}");
        let bytes = axum::body::to_bytes(response.into_body(), 2 << 20)
            .await
            .expect("body");
        let body = String::from_utf8_lossy(&bytes);
        assert!(body.contains("principal=false"), "{body}");
    }

    #[tokio::test]
    async fn an_expired_cookie_is_cleared() {
        let cookie = format!("_token={}", expired_token());
        let response = response_with_cookie("/home", Some(&cookie)).await;
        assert_eq!(response.status(), StatusCode::OK);
        let cookies = set_cookies(&response);
        assert!(
            cookies
                .iter()
                .any(|cookie| cookie.starts_with("_token=") && cookie.contains("Max-Age=0")),
            "expected a clearing cookie, got {cookies:?}"
        );
    }

    #[tokio::test]
    async fn the_clear_cookie_precedes_ssr_route_cookies() {
        let response = router()
            .oneshot(
                Request::builder()
                    .uri("/home")
                    .header(header::COOKIE, "_token=not.a.jwt")
                    .header(header::ACCEPT_LANGUAGE, "de-DE,de;q=0.9")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .expect("render");
        assert_eq!(response.status(), StatusCode::OK);
        let cookies = set_cookies(&response);
        let clear = cookies
            .iter()
            .position(|cookie| cookie.starts_with("_token=") && cookie.contains("Max-Age=0"))
            .unwrap_or_else(|| panic!("expected a clearing cookie, got {cookies:?}"));
        let locale = cookies
            .iter()
            .position(|cookie| cookie.starts_with("airflow_ui_locale=de"))
            .unwrap_or_else(|| panic!("expected the route locale cookie, got {cookies:?}"));
        assert!(clear < locale, "{cookies:?}");
    }

    #[tokio::test]
    async fn an_invalid_cookie_answers_403_and_is_cleared() {
        // Sets the secret: without one every token answers 401.
        valid_token();
        let response = response_with_cookie("/ui/api/pools", Some("_token=not.a.jwt")).await;
        assert_eq!(response.status(), StatusCode::FORBIDDEN);
        let cookies = set_cookies(&response);
        assert!(
            cookies
                .iter()
                .any(|cookie| cookie.starts_with("_token=") && cookie.contains("Max-Age=0")),
            "expected a clearing cookie, got {cookies:?}"
        );
    }

    #[tokio::test]
    async fn the_refresh_middleware_skips_health() {
        let response = response_with_cookie("/ui/api/health", Some("_token=not.a.jwt")).await;
        assert_eq!(response.status(), StatusCode::OK);
        assert!(set_cookies(&response).is_empty());
    }

    #[tokio::test]
    async fn the_health_server_function_answers() {
        let response = router()
            .oneshot(
                Request::builder()
                    .uri("/ui/api/health")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .expect("health");
        assert_eq!(response.status(), StatusCode::OK);
        let bytes = axum::body::to_bytes(response.into_body(), 1 << 20)
            .await
            .expect("body");
        // Server functions answer with a small JSON envelope in 0.7.
        let body = String::from_utf8_lossy(&bytes);
        assert!(body.contains("ok"), "{body}");
    }

    #[tokio::test]
    async fn the_ui_alias_renders_the_rust_error_page() {
        let app = router();
        for path in ["/ui", "/ui/", "/ui/does/not/exist"] {
            let response = app
                .clone()
                .oneshot(Request::builder().uri(path).body(Body::empty()).unwrap())
                .await
                .expect("render");
            let status = response.status();
            let bytes = axum::body::to_bytes(response.into_body(), 2 << 20)
                .await
                .expect("body");
            let body = String::from_utf8_lossy(&bytes);
            assert_eq!(status, StatusCode::OK, "{path}: {body}");
            assert!(body.contains("airflow-error-card"), "{path}: {body}");
        }
    }

    #[tokio::test]
    async fn ssr_localizes_the_nav_and_mirrors_an_inferred_language() {
        let response = router()
            .oneshot(
                Request::builder()
                    .uri("/home")
                    .header(header::ACCEPT_LANGUAGE, "de-DE,de;q=0.9")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .expect("render");
        assert_eq!(response.status(), StatusCode::OK);
        let cookies: Vec<String> = response
            .headers()
            .get_all(header::SET_COOKIE)
            .iter()
            .filter_map(|value| value.to_str().ok())
            .map(str::to_string)
            .collect();
        assert!(
            cookies
                .iter()
                .any(|cookie| cookie.contains("airflow_ui_locale=de") && cookie.contains("Path=/")),
            "{cookies:?}"
        );

        let body = axum::body::to_bytes(response.into_body(), 2 << 20)
            .await
            .expect("body");
        let body = String::from_utf8_lossy(&body);
        assert!(body.contains("Verwaltung"), "German nav: {body}");
    }

    #[tokio::test]
    async fn ssr_prefers_the_locale_cookie_over_accept_language() {
        let response = router()
            .oneshot(
                Request::builder()
                    .uri("/home")
                    .header(header::ACCEPT_LANGUAGE, "en-US,en;q=0.9")
                    .header(header::COOKIE, "airflow_ui_locale=de")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .expect("render");
        assert_eq!(response.status(), StatusCode::OK);
        assert!(
            response.headers().get(header::SET_COOKIE).is_none(),
            "an explicit cookie must not be rewritten"
        );
        let body = axum::body::to_bytes(response.into_body(), 2 << 20)
            .await
            .expect("body");
        let body = String::from_utf8_lossy(&body);
        assert!(body.contains("Verwaltung"), "cookie locale wins: {body}");
    }
}
