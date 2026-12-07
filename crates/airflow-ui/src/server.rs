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

/// The permission the reference UI API applies to a Dag read (`is_authorized_dag`): the FAB
/// `DAGs` read or a `DAG:{dag_id}` grant. The raw route does not go through `FullstackContext`,
/// so it verifies the same cookie/Bearer token directly.
async fn authorize_grid_reader(headers: &HeaderMap, dag_id: &str) -> Result<(), Response> {
    use airflow_fab::authorize::{Entity, Permissions, authorize_dag};

    let unauthorized = || grid_error(StatusCode::UNAUTHORIZED, "Not authenticated");
    let Some(token) = crate::data::auth::token_from_headers(headers) else {
        return Err(unauthorized());
    };
    let claims = airflow_auth::verify(&token).map_err(|_| unauthorized())?;
    if let Some(jti) = claims.jti.as_deref()
        && airflow_db::revoked(jti).await.unwrap_or(true)
    {
        return Err(unauthorized());
    }
    let user = claims.sub.as_deref().ok_or_else(unauthorized)?;
    let permissions = Permissions::load(user)
        .await
        .map_err(|_| grid_error(StatusCode::INTERNAL_SERVER_ERROR, "Internal Server Error"))?;
    if !authorize_dag(&permissions, "GET", Some(dag_id), Entity::None) {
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
    let run_ids: Vec<String> =
        form_urlencoded::parse(query.as_deref().unwrap_or_default().as_bytes())
            .filter(|(key, _)| key.as_ref() == "run_ids")
            .map(|(_, value)| value.into_owned())
            .collect();
    let Some(pool) = airflow_db::pool().await else {
        return grid_error(StatusCode::INTERNAL_SERVER_ERROR, "Internal Server Error");
    };
    let (sender, receiver) = tokio::sync::mpsc::channel::<Bytes>(4);
    tokio::spawn(async move {
        for run_id in run_ids {
            match airflow_api_core::ui::grid::grid_ti_summaries_for_run(pool, &dag_id, &run_id)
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

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Once;
    use std::time::{SystemTime, UNIX_EPOCH};

    use axum::body::Body;
    use axum::http::{Request, StatusCode, header};
    use serde::Serialize;
    use tower::ServiceExt;

    async fn get(path: &str) -> (StatusCode, String, String) {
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

    #[tokio::test]
    async fn ssr_renders_a_placeholder_for_every_family() {
        for (path, title) in [
            ("/home", "Dashboard"),
            ("/dags/canary/runs/manual__1", "Task instances"),
            ("/dags/canary/runs/manual__1/tasks/consume/logs", "Logs"),
            (
                "/dags/canary/runs/manual__1/tasks/group/g",
                "Task instances",
            ),
            ("/dags/canary/tasks/group/g", "Task overview"),
            ("/assets/asset:1", "Assets"),
            ("/plugin/my-page/deep", "Plugin"),
            ("/no/such/page", "Page not found"),
        ] {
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
    async fn ssr_renders_the_dags_page_with_its_data_shell() {
        let (status, content_type, body) = get("/dags").await;
        assert_eq!(status, StatusCode::OK);
        assert!(content_type.starts_with("text/html"));
        assert!(body.contains("Dags"), "{body}");
        assert!(
            body.contains(r#"data-testid="data-table-header""#),
            "{body}"
        );
        assert!(body.contains(r#"class="dags-page""#), "{body}");
        assert!(body.contains(r#"class="airflow-data-table""#), "{body}");
        assert!(body.contains(r#"data-testid="card-no-rows""#), "{body}");
        assert!(body.contains("initial_dioxus_hydration_data"), "{body}");
        assert!(body.contains("<title>Dags - Airflow</title>") || body.contains("Dags - Airflow"));
        assert!(body.contains("401"), "{body}");
    }

    #[tokio::test]
    async fn ssr_renders_the_dag_page_tabs_with_the_header_and_tab_strip() {
        for (path, marker) in [
            ("/dags/canary", r#"class="dag-overview""#),
            ("/dags/canary/tasks", r#"class="dag-tasks""#),
            ("/dags/canary/details", r#"data-testid="detail-outlet""#),
        ] {
            let (status, content_type, body) = get(path).await;
            assert_eq!(status, StatusCode::OK, "{path}");
            assert!(
                content_type.starts_with("text/html"),
                "{path}: {content_type}"
            );
            assert!(
                body.contains(r#"data-testid="header-card""#),
                "{path} header: {body}"
            );
            assert!(
                body.contains(r#"href="/dags/canary/tasks""#),
                "{path} tab strip: {body}"
            );
            assert!(
                body.contains(r#"data-testid="detail-tabs""#),
                "{path} tabs: {body}"
            );
            assert!(body.contains(marker), "{path} outlet: {body}");
            // Without a token every data server function answers 401; the page still renders.
            assert!(body.contains("401"), "{path}: {body}");
        }
    }

    #[tokio::test]
    async fn ssr_renders_the_read_only_admin_pages_with_their_titles() {
        for (path, title, heading) in [
            ("/configs", "Config", "0 Configs"),
            ("/plugins", "Plugins", "Plugins"),
            ("/providers", "Providers", "Providers"),
            ("/jobs", "Jobs", "Jobs"),
        ] {
            let (status, content_type, body) = get(path).await;
            assert_eq!(status, StatusCode::OK, "{path}");
            assert!(
                content_type.starts_with("text/html"),
                "{path}: {content_type}"
            );
            assert!(
                body.contains(&format!("<title>{title} - Airflow</title>")),
                "{path} title: {body}"
            );
            assert!(
                body.contains(r#"data-testid="data-table-header""#),
                "{path} table header: {body}"
            );
            assert!(
                body.contains(&format!(">{heading}<")),
                "{path} heading {heading}: {body}"
            );
            // Without a token every data server function answers 401; the page still renders.
            assert!(body.contains("401"), "{path}: {body}");
        }
    }

    #[tokio::test]
    async fn ssr_renders_the_pools_page_with_its_data_shell() {
        let (status, content_type, body) = get("/pools").await;
        assert_eq!(status, StatusCode::OK);
        assert!(content_type.starts_with("text/html"));
        assert!(body.contains("Pools"), "{body}");
        assert!(
            body.contains(r#"data-testid="data-table-header""#),
            "{body}"
        );
        assert!(body.contains(r#"class="pools-page""#), "{body}");
        assert!(body.contains(r#"class="airflow-data-table""#), "{body}");
        assert!(body.contains(r#"data-testid="card-no-rows""#), "{body}");
        assert!(body.contains("initial_dioxus_hydration_data"), "{body}");
        // The page title composes the instance name like `useDocumentTitleProvider`.
        assert!(
            body.contains("<title>Pools - Airflow</title>") || body.contains("Pools - Airflow")
        );
        // Without a token both server functions answer 401; the page still renders its shell.
        assert!(body.contains("401"), "{body}");
    }

    #[tokio::test]
    async fn ssr_renders_the_connections_page_with_its_data_shell() {
        let (status, content_type, body) = get("/connections").await;
        assert_eq!(status, StatusCode::OK);
        assert!(content_type.starts_with("text/html"));
        assert!(body.contains("Connections"), "{body}");
        assert!(
            body.contains(r#"data-testid="data-table-header""#),
            "{body}"
        );
        assert!(body.contains(r#"class="connections-page""#), "{body}");
        assert!(body.contains(r#"data-testid="table-list""#), "{body}");
        assert!(body.contains(r#"data-testid="search-dags""#), "{body}");
        assert!(body.contains("initial_dioxus_hydration_data"), "{body}");
        assert!(
            body.contains("<title>Connections - Airflow</title>")
                || body.contains("Connections - Airflow")
        );
        // Without a token both server functions answer 401; the page still renders its shell.
        assert!(body.contains("401"), "{body}");
    }

    #[tokio::test]
    async fn a_path_server_function_reaches_its_permission_check() {
        // A path-parameter server function must reach the handler (401 without a token), never
        // fail path extraction: the front door's `is_server_fn` matcher and the macro's extractor
        // have to agree on the route shape.
        let response = router()
            .oneshot(
                Request::builder()
                    .uri("/ui/api/grid/runs/canary?query=limit%3D1")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .expect("server function");
        assert_eq!(response.status(), StatusCode::UNAUTHORIZED);
        let bytes = axum::body::to_bytes(response.into_body(), 1 << 20)
            .await
            .expect("body");
        assert!(
            !String::from_utf8_lossy(&bytes).contains("Wrong number of path arguments"),
            "{}",
            String::from_utf8_lossy(&bytes)
        );
    }

    #[tokio::test]
    async fn a_query_string_server_function_parses_its_named_query() {
        // A `?query` parameter is a named field, not the raw catch-all: a catch-all (`?:query`)
        // asks `serde_qs` for a primitive, which it cannot deserialize.
        let response = router()
            .oneshot(
                Request::builder()
                    .uri("/ui/api/detail/dag/canary/task_instances?query=limit%3D1")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .expect("server function");
        assert_eq!(response.status(), StatusCode::UNAUTHORIZED);
        let bytes = axum::body::to_bytes(response.into_body(), 1 << 20)
            .await
            .expect("body");
        assert!(
            !String::from_utf8_lossy(&bytes).contains("cannot deserialize primitive"),
            "{}",
            String::from_utf8_lossy(&bytes)
        );
    }

    #[tokio::test]
    async fn ssr_renders_the_global_run_lists_without_a_principal() {
        for (path, title) in [
            ("/dag_runs", "Dag Runs - Airflow"),
            ("/task_instances", "Task Instances - Airflow"),
        ] {
            let (status, content_type, body) = get(path).await;
            assert_eq!(status, StatusCode::OK, "{path}");
            assert!(content_type.starts_with("text/html"), "{path}");
            assert!(body.contains(title), "{path}: {body}");
            assert!(body.contains(r#"class="runs-page""#), "{path}");
            assert!(
                body.contains(r#"data-testid="data-table-header""#),
                "{path}"
            );
            assert!(body.contains(r#"data-testid="table-no-rows""#), "{path}");
            assert!(body.contains(r#"class="airflow-nav-tabs""#), "{path}");
            assert!(body.contains("initial_dioxus_hydration_data"), "{path}");
            // Both data server functions answer 401 without a token; the shell still renders.
            assert!(body.contains("401"), "{path}");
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

    #[tokio::test]
    async fn every_method_of_a_shared_endpoint_is_registered() {
        assert!(is_server_fn(&axum::http::Method::GET, "/ui/api/pools"));
        assert!(is_server_fn(&axum::http::Method::POST, "/ui/api/pools"));
        assert!(is_server_fn(&axum::http::Method::DELETE, "/ui/api/pools"));
        assert!(is_server_fn(
            &axum::http::Method::DELETE,
            "/ui/api/variables"
        ));
        assert!(is_server_fn(
            &axum::http::Method::GET,
            "/ui/api/connections"
        ));
        assert!(is_server_fn(
            &axum::http::Method::POST,
            "/ui/api/connections"
        ));
        assert!(is_server_fn(
            &axum::http::Method::PATCH,
            "/ui/api/connections"
        ));
        assert!(is_server_fn(
            &axum::http::Method::DELETE,
            "/ui/api/connections"
        ));
        assert!(is_server_fn(
            &axum::http::Method::GET,
            "/ui/api/connections/hook_meta"
        ));
        assert!(is_server_fn(
            &axum::http::Method::POST,
            "/ui/api/connections/test"
        ));
        assert!(is_server_fn(
            &axum::http::Method::POST,
            "/ui/api/connections/bulk_delete"
        ));
        assert!(is_server_fn(&axum::http::Method::GET, "/ui/api/config"));
        assert!(is_server_fn(&axum::http::Method::GET, "/ui/api/shell"));
        assert!(is_server_fn(&axum::http::Method::GET, "/ui/api/dag_runs"));
        assert!(is_server_fn(
            &axum::http::Method::GET,
            "/ui/api/task_instances"
        ));
        for path in [
            "/ui/api/dag_runs/bulk",
            "/ui/api/dag_runs/clear",
            "/ui/api/dag_runs/patch",
            "/ui/api/task_instances/bulk",
            "/ui/api/task_instances/clear",
            "/ui/api/task_instances/patch",
        ] {
            assert!(is_server_fn(&axum::http::Method::POST, path), "{path}");
            assert!(!is_server_fn(&axum::http::Method::GET, path), "{path}");
        }
        // A method a path does not register stays unmatched.
        assert!(is_server_fn(&axum::http::Method::PATCH, "/ui/api/pools"));
        assert!(!is_server_fn(&axum::http::Method::PUT, "/ui/api/pools"));
        assert!(!is_server_fn(
            &axum::http::Method::GET,
            "/ui/api/pools/default_pool"
        ));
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

    /// A valid `_token` without a `jti`, so the middleware does not need the database.
    fn valid_token() -> String {
        static ONCE: Once = Once::new();
        ONCE.call_once(|| unsafe {
            std::env::set_var("AIRFLOW__API_AUTH__JWT_SECRET", "ui-data-test-secret");
            std::env::set_var("AIRFLOW__API_AUTH__JWT_AUDIENCE", "apache-airflow");
            std::env::remove_var("AIRFLOW__API_AUTH__JWT_ISSUER");
        });
        #[derive(Serialize)]
        struct Claims {
            sub: String,
            exp: i64,
            iat: i64,
            nbf: i64,
            aud: String,
        }
        let now = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .expect("clock")
            .as_secs() as i64;
        let header = jsonwebtoken::Header::new(jsonwebtoken::Algorithm::HS512);
        let claims = Claims {
            sub: "1".into(),
            exp: now + 600,
            iat: now,
            nbf: now,
            aud: "apache-airflow".into(),
        };
        jsonwebtoken::encode(
            &header,
            &claims,
            &jsonwebtoken::EncodingKey::from_secret(b"ui-data-test-secret").expect("key"),
        )
        .expect("token")
    }

    #[tokio::test]
    async fn a_valid_token_puts_the_principal_in_the_render_context() {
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
        assert!(set_cookies(&response).is_empty());
        let bytes = axum::body::to_bytes(response.into_body(), 2 << 20)
            .await
            .expect("body");
        let body = String::from_utf8_lossy(&bytes);
        assert!(body.contains("principal=true"), "{body}");
    }

    #[tokio::test]
    async fn an_unauthenticated_server_function_answers_401_and_clears_the_cookie() {
        let response = response_with_cookie("/ui/api/pools", Some("_token=not.a.jwt")).await;
        assert_eq!(response.status(), StatusCode::UNAUTHORIZED);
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
