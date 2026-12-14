//! The 3.4.0 UI assets: `/ui` is the SPA shell and `/static` is the dist directory.
//!
//! Sources: `core_api/app.py:172-199` (`StaticFiles(directory=dist, html=True)` under `/static` and
//! the `webapp` catch-all that returns `index.html` for every `/ui` path). The dist comes from the
//! reference image (`airflow/ui/dist`, 24 MB); `RUST_UI_DIST` points at it and without it the
//! route keeps proxying to the original.
//!
//! With `[rust_ui] mode = rust` (`AIRFLOW__RUST_UI__MODE`) the front door additionally serves the
//! Dioxus UI: owned page prefixes go to the Dioxus router in-process, server functions live under
//! `/ui/api/`, and the built client lives under `/static/rust-ui/`. Every other page keeps the
//! React SPA exactly as in `react` mode; see `docs/research/ui-dioxus-fullstack.md` section 2.

use std::path::{Path, PathBuf};
use std::sync::OnceLock;

use axum::extract::Request;
use axum::http::{Method, StatusCode, header};
use axum::response::{IntoResponse, Response};
use tower::ServiceExt;

use crate::auth;
use crate::original::Original;

/// `RUST_UI_DIST` when it exists; `None` keeps the original as the answer.
pub fn dist() -> Option<String> {
    let path = std::env::var("RUST_UI_DIST")
        .ok()
        .filter(|value| !value.is_empty())?;
    Path::new(&path).is_dir().then_some(path)
}

fn not_found() -> Response {
    (
        StatusCode::NOT_FOUND,
        [(header::CONTENT_TYPE, "application/json")],
        r#"{"detail":"Not Found"}"#,
    )
        .into_response()
}

/// Reject anything that could escape the dist root before joining.
fn safe_path(raw: &str) -> Option<PathBuf> {
    let mut path = PathBuf::new();
    for segment in raw.split('/') {
        if segment.is_empty()
            || segment == "."
            || segment == ".."
            || segment.contains('\\')
            || segment.contains('\0')
        {
            return None;
        }
        path.push(segment);
    }
    Some(path)
}

fn content_type(path: &Path) -> &'static str {
    match path.extension().and_then(|extension| extension.to_str()) {
        Some("js" | "mjs") => "text/javascript; charset=utf-8",
        Some("css") => "text/css; charset=utf-8",
        Some("html") => "text/html; charset=utf-8",
        Some("json") => "application/json",
        Some("png") => "image/png",
        Some("svg") => "image/svg+xml",
        Some("ico") => "image/vnd.microsoft.icon",
        Some("woff") => "font/woff",
        Some("woff2") => "font/woff2",
        Some("ttf") => "font/ttf",
        Some("map") => "application/json",
        Some("txt") => "text/plain; charset=utf-8",
        Some("wasm") => "application/wasm",
        _ => "application/octet-stream",
    }
}

pub async fn index(dist: &str) -> Response {
    match tokio::fs::read_to_string(Path::new(dist).join("index.html")).await {
        Ok(template) => (
            StatusCode::OK,
            [(header::CONTENT_TYPE, "text/html; charset=utf-8")],
            render_index(&template, &base_path()),
        )
            .into_response(),
        Err(_) => not_found(),
    }
}

/// `core_api/app.py:226-234`: `index.html` is a Jinja template. The only dynamic parts are the
/// base path and the React-app preload bundles; with no React plugin the loop renders nothing
/// (Jinja leaves the four spaces before the `{% for %}` and the newline after `{% endfor %}`).
fn render_index(template: &str, base: &str) -> String {
    // Jinja's `keep_trailing_newline=False` drops one newline from the template source.
    let template = template.strip_suffix('\n').unwrap_or(template);
    let rendered = match (
        template.find("    {% for "),
        template.find("    {% endfor %}\n"),
    ) {
        (Some(start), Some(end)) => format!(
            "{}{}{}",
            &template[..start],
            "    \n",
            &template[end + "    {% endfor %}\n".len()..]
        ),
        _ => template.to_string(),
    };
    rendered.replace("{{ backend_server_base_url }}", base)
}

/// `request.base_url.path`: the path of `[api] base_url` when configured, else `/`.
fn base_path() -> String {
    let Some(base_url) = airflow_config::get("api", "base_url").filter(|value| !value.is_empty())
    else {
        return "/".to_string();
    };
    let Some(scheme) = base_url.find("://") else {
        return "/".to_string();
    };
    base_url[scheme + 3..]
        .find('/')
        .map(|slash| base_url[scheme + 3 + slash..].to_string())
        .filter(|path| !path.is_empty())
        .unwrap_or_else(|| "/".to_string())
}

pub async fn static_file(dist: &Path, raw: &str) -> Response {
    let Some(relative) = safe_path(raw) else {
        return not_found();
    };
    let path = dist.join(relative);
    match tokio::fs::read(&path).await {
        Ok(bytes) => (
            StatusCode::OK,
            [(header::CONTENT_TYPE, content_type(&path))],
            bytes,
        )
            .into_response(),
        Err(_) => not_found(),
    }
}

/// Resolve a `/assets/<file>` request to a file written by `dx` in the public directory.
///
/// `dioxus-primitives`' `asset!` macro resolves assets under `/assets/` because the app has no
/// Dioxus base path, while the build rewrites the index and JS to `/static/rust-ui/`. Only exact
/// files that exist in the dx `assets/` directory are served, so the Airflow `/assets` page keeps
/// its route.
fn dx_asset_file(dist: &Path, raw: &str) -> Option<String> {
    let file = raw.strip_prefix("/assets/")?;
    let relative = format!("assets/{file}");
    let path = dist.join(safe_path(&relative)?);
    path.is_file().then_some(relative)
}

/// `core_api/app.py:init_ui_translation_views` registers these before the static mount:
/// `languages.json` always, and the merged plugin locale files when a plugin contributes. The
/// dist alone cannot answer them, so the fallback keeps them.
fn dynamic_translation_path(path: &str) -> bool {
    path == "i18n/languages.json" || path.starts_with("i18n/locales/")
}

/// Every path served by upstream's `ui_router` (`api_fastapi/core_api/routes/ui/*.py`). The
/// upstream app registers the UI API before the SPA catch-all, so these must go to the Python
/// fallback, never get `index.html`; `{param}` matches one non-empty segment.
const UI_API_PATTERNS: &[&str] = &[
    "assets",
    "next_run_assets/{dag_id}",
    "auth/menus",
    "auth/me",
    "auth/token",
    "backfills",
    "calendar/{dag_id}",
    "calendar/{dag_id}/deadlines",
    "config",
    "connections/hook_meta",
    "dags",
    "dags/timetable_types",
    "dags/folders",
    "dags/run_state_counts",
    "dags/recent_task_instance_state_counts",
    "dags/{dag_id}/latest_run",
    "dags/{dag_id}/dagRuns/{dag_run_id}/stats",
    "dags/{dag_id}/dagRuns/{dag_run_id}/deadlines",
    "dags/{dag_id}/dagRuns/{dag_run_id}/execution",
    "dags/{dag_id}/dagRuns/{dag_run_id}/callbacks/{callback_id}/logs",
    "dags/{dag_id}/deadlineAlerts",
    "dashboard/historical_metrics_data",
    "dashboard/dag_stats",
    "dependencies",
    "gantt/{dag_id}/{run_id}",
    "grid/structure/{dag_id}",
    "grid/runs/{dag_id}",
    "grid/ti_summaries/{dag_id}",
    "grid/loop/{dag_id}/{run_id}/{group_id}",
    "grid/loop-history/{dag_id}/{group_id}",
    "partitioned_dag_runs",
    "pending_partitioned_dag_run/{dag_id}",
    "structure/structure_data",
    "teams",
];

pub(crate) fn api_path(path: &str) -> bool {
    let path = path.trim_end_matches('/');
    let segments: Vec<&str> = path.trim_start_matches('/').split('/').collect();
    UI_API_PATTERNS.iter().any(|pattern| {
        let pattern: Vec<&str> = pattern.split('/').collect();
        pattern.len() == segments.len()
            && pattern
                .iter()
                .zip(&segments)
                .all(|(expected, actual)| expected.starts_with('{') || expected == actual)
    })
}

/// Proxies when no dist is configured, otherwise answers from it.
pub async fn ui_or_proxy(original: Original, req: axum::extract::Request) -> Response {
    match dist() {
        Some(dist) => index(&dist).await,
        None => crate::original::proxy(axum::extract::State(original), req).await,
    }
}

pub async fn static_or_proxy(
    original: Original,
    path: String,
    req: axum::extract::Request,
) -> Response {
    if dynamic_translation_path(&path) {
        return crate::original::proxy(axum::extract::State(original), req).await;
    }
    match dist() {
        Some(dist) => static_file(Path::new(&dist), &path).await,
        None => crate::original::proxy(axum::extract::State(original), req).await,
    }
}

/// Which UI the front door serves for a page URL: the original React SPA or the Dioxus app.
///
/// `[rust_ui] mode` comes from `airflow.cfg`, overridable with `AIRFLOW__RUST_UI__MODE`; an
/// unknown value is treated as `react` so a typo never changes what users see.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Mode {
    React,
    Rust,
}

impl Mode {
    pub fn from_config(value: Option<&str>) -> Self {
        match value.map(str::trim) {
            Some(value) if value.eq_ignore_ascii_case("rust") => Self::Rust,
            _ => Self::React,
        }
    }

    pub fn is_rust(self) -> bool {
        self == Self::Rust
    }
}

pub fn mode() -> Mode {
    Mode::from_config(airflow_config::get("rust_ui", "mode").as_deref())
}

/// One Dioxus router for the process. Built only in `rust` mode so `react` mode keeps its
/// startup and memory exactly as before.
fn dioxus_router() -> Option<&'static axum::Router> {
    static ROUTER: OnceLock<Option<axum::Router>> = OnceLock::new();
    ROUTER
        .get_or_init(|| mode().is_rust().then(::airflow_ui::server::router))
        .as_ref()
}

/// Build the Dioxus router at startup to surface a broken `DIOXUS_PUBLIC_PATH` immediately.
pub fn init() {
    if mode().is_rust() && ::airflow_ui::server::assets_dir().is_none() {
        eprintln!(
            "airflow: [rust_ui] mode = rust but DIOXUS_PUBLIC_PATH does not contain the dx build; \
             pages will render without hydration"
        );
    }
    let _ = dioxus_router();
}

async fn render(router: &axum::Router, req: Request) -> Response {
    // The front door reaches this function through its own wildcard routes (`/ui/api/{*path}` and
    // the page fallback). Axum appends an inner router's captures to `UrlParams` already in the
    // request, so a server function's `Path<T>` would see the outer wildcard as an extra
    // parameter. Start the inner dispatch with empty extensions: the Dioxus router installs its
    // own `MatchedPath`/`UrlParams` and its `refresh_jwt` middleware installs the principal.
    let (mut parts, body) = req.into_parts();
    parts.extensions.clear();
    let req = Request::from_parts(parts, body);
    router.clone().oneshot(req).await.unwrap_or_else(|error| {
        eprintln!("airflow: the Dioxus UI failed to render: {error}");
        (StatusCode::INTERNAL_SERVER_ERROR, "Dioxus UI render failed").into_response()
    })
}

/// The capability gate from `docs/research/ui-dioxus-fullstack.md` sections 3.5 and 4.4: a
/// deployment the Dioxus UI cannot represent correctly stays on React.
///
/// - a non-root `[api] base_url` needs a runtime base path Dioxus 0.7 does not have;
/// - `core.multi_team` changes visibility in ways the native pages do not implement yet;
/// - a user without the global `DAGs` read has per-Dag grants, and native lists would leak or
///   omit rows until the filtering is ported. This check is applied to every owned page while the
///   manifest is empty; the unit that owns a non-DAG page can narrow it to the DAG-scoped
///   families if that page's native authorization is already exact.
fn environment_supported(base_path: &str, multi_team: bool) -> bool {
    base_path == "/" && !multi_team
}

fn multi_team() -> bool {
    airflow_config::get("core", "multi_team")
        .is_some_and(|value| value.trim().eq_ignore_ascii_case("true") || value.trim() == "1")
}

async fn capabilities_allow(user: Option<String>) -> bool {
    environment_supported(&base_path(), multi_team()) && auth::reads_all_dags(user).await
}

/// The root fallback: an owned page prefix is rendered by Dioxus when the deployment and the
/// caller are supported; every other path keeps the original answer (the React SPA or a
/// backend proxy).
pub async fn page_or_proxy(original: Original, req: Request) -> Response {
    if mode().is_rust()
        && req.method() == Method::GET
        && let Some(dir) = ::airflow_ui::server::assets_dir()
        && let Some(file) = dx_asset_file(&dir, req.uri().path())
    {
        return static_file(&dir, &file).await;
    }
    if mode().is_rust()
        && req.method() == Method::GET
        && ::airflow_ui::route_ownership::owned(req.uri().path())
    {
        let user = auth::user_id(&req);
        if capabilities_allow(user).await
            && let Some(router) = dioxus_router()
        {
            return render(router, req).await;
        }
    }
    crate::original::proxy(axum::extract::State(original), req).await
}

/// `/ui/api/*`: Dioxus server functions. In `react` mode no such namespace exists upstream, so a
/// GET keeps today's answer (the SPA shell) and the other methods keep proxying.
pub async fn ui_api_or_react(original: Original, req: Request) -> Response {
    if mode().is_rust() {
        if let Some(router) = dioxus_router()
            && ::airflow_ui::server::is_server_fn(req.method(), req.uri().path())
        {
            return render(router, req).await;
        }
        return not_found();
    }
    if matches!(*req.method(), Method::GET | Method::HEAD) {
        ui_or_proxy(original, req).await
    } else {
        crate::original::proxy(axum::extract::State(original), req).await
    }
}

/// `/static/rust-ui/*`: the `dx build` output (`DIOXUS_PUBLIC_PATH`). The raw index is not
/// served: only the SSR handler may answer with it, because it injects the hydration payload.
pub async fn dioxus_asset_or_react(original: Original, path: String, req: Request) -> Response {
    if mode().is_rust() {
        let Some(dir) = ::airflow_ui::server::assets_dir() else {
            return not_found();
        };
        if path == "index.html" {
            return not_found();
        }
        return static_file(&dir, &path).await;
    }
    static_or_proxy(original, format!("rust-ui/{path}"), req).await
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn ui_api_paths_are_not_the_spa() {
        for path in [
            "config",
            "dags",
            "dags/timetable_types",
            "dashboard/dag_stats",
            "grid/runs/canary",
            "partitioned_dag_runs",
            "teams",
            "auth/menus",
        ] {
            assert!(api_path(path), "{path} must be an API path");
        }
        for path in [
            "",
            "home",
            "dags/canary",
            "dags/canary/grid",
            "some/unknown/page",
            "assets/foo",
        ] {
            assert!(!api_path(path), "{path} must get the shell");
        }
    }

    #[test]
    fn translation_routes_stay_on_the_fallback() {
        assert!(dynamic_translation_path("i18n/languages.json"));
        assert!(dynamic_translation_path("i18n/locales/pt-BR/common.json"));
        assert!(!dynamic_translation_path("assets/index-abc.js"));
        assert!(!dynamic_translation_path("pin_32.png"));
    }

    #[test]
    fn paths_stay_inside_the_dist() {
        assert!(safe_path("assets/index-abc.js").is_some());
        assert!(safe_path("").is_none());
        assert!(safe_path("../config").is_none());
        assert!(safe_path("a/../../b").is_none());
        assert!(safe_path("a//b").is_none());
        assert!(safe_path("a\\b").is_none());
        assert!(safe_path("a/./b").is_none());
    }

    #[tokio::test]
    async fn dx_assets_are_served_only_for_exact_built_files() {
        let root =
            std::env::temp_dir().join(format!("airflow-ui-dx-assets-{}", std::process::id()));
        let assets = root.join("assets");
        std::fs::create_dir_all(&assets).expect("temp assets");
        std::fs::write(
            assets.join("focus-trap-dxh123.js"),
            "window.createFocusTrap = () => {};",
        )
        .expect("fixture asset");
        std::fs::write(root.join("index.html"), "<html></html>").expect("index");

        let file = dx_asset_file(&root, "/assets/focus-trap-dxh123.js").expect("dx asset");
        assert_eq!(file, "assets/focus-trap-dxh123.js");
        let response = static_file(&root, &file).await;
        assert_eq!(response.status(), StatusCode::OK);
        assert!(
            response
                .headers()
                .get(header::CONTENT_TYPE)
                .and_then(|value| value.to_str().ok())
                .is_some_and(|value| value.starts_with("text/javascript")),
            "a served dx asset must keep the JavaScript MIME type"
        );
        assert!(dx_asset_file(&root, "/assets/missing.js").is_none());
        assert!(dx_asset_file(&root, "/assets/").is_none());
        assert!(dx_asset_file(&root, "/assets/../index.html").is_none());
        assert!(dx_asset_file(&root, "/assets/a/../../index.html").is_none());
        assert!(dx_asset_file(&root, "/assets/focus-trap-dxh123.js/extra").is_none());
        assert!(dx_asset_file(&root, "/static/rust-ui/assets/focus-trap-dxh123.js").is_none());

        let _ = std::fs::remove_dir_all(root);
    }

    #[test]
    fn mode_defaults_to_react_and_only_rust_opts_in() {
        assert_eq!(Mode::from_config(None), Mode::React);
        assert_eq!(Mode::from_config(Some("")), Mode::React);
        assert_eq!(Mode::from_config(Some("react")), Mode::React);
        assert_eq!(Mode::from_config(Some("Rust")), Mode::Rust);
        assert_eq!(Mode::from_config(Some(" rust ")), Mode::Rust);
        // A typo must not switch users to a partially ported UI.
        assert_eq!(Mode::from_config(Some("rus")), Mode::React);
    }

    #[test]
    fn unsupported_deployments_stay_on_react() {
        assert!(environment_supported("/", false));
        assert!(!environment_supported("/airflow", false));
        assert!(!environment_supported("/", true));
        assert!(!environment_supported("/airflow", true));
    }

    #[tokio::test]
    async fn a_server_function_path_parameter_survives_the_ui_api_wildcard() {
        use axum::body::Body;
        use axum::routing::any;
        use tower::ServiceExt;

        // The front door matches `/ui/api/{*path}` and forwards the request to the Dioxus
        // router. Axum would otherwise leave the wildcard in `UrlParams`, and the server
        // function's `Path<T>` would see two parameters.
        let app = axum::Router::new().route(
            "/ui/api/{*path}",
            any(|req: Request| async move { render(&::airflow_ui::server::router(), req).await }),
        );
        let response = app
            .oneshot(
                Request::builder()
                    .uri("/ui/api/grid/runs/canary?query=limit%3D1")
                    .body(Body::empty())
                    .expect("request"),
            )
            .await
            .expect("route");
        let status = response.status();
        let bytes = axum::body::to_bytes(response.into_body(), 1 << 16)
            .await
            .expect("body");
        assert_eq!(
            status,
            StatusCode::UNAUTHORIZED,
            "{}",
            String::from_utf8_lossy(&bytes)
        );
        assert!(
            !String::from_utf8_lossy(&bytes).contains("Wrong number of path arguments"),
            "{}",
            String::from_utf8_lossy(&bytes)
        );
    }

    #[tokio::test]
    async fn the_new_namespaces_win_over_the_ui_and_static_catch_alls() {
        use axum::body::Body;
        use axum::routing::{any, get};

        let app = axum::Router::new()
            .route("/ui/{*path}", get(|| async { "react-ui" }))
            // `any` must not be followed by `MethodRouter::fallback`: that replaces the
            // all-methods handler, which silently sends every server function to the proxy.
            .route("/ui/api/{*path}", any(|| async { "dioxus-api" }))
            .route("/static/{*path}", get(|| async { "react-static" }))
            .route("/static/rust-ui/{*path}", get(|| async { "dioxus-static" }));
        for (method, uri, expected) in [
            ("GET", "/ui/config", "react-ui"),
            ("GET", "/ui/api/health", "dioxus-api"),
            ("POST", "/ui/api/health", "dioxus-api"),
            ("GET", "/static/assets/app.js", "react-static"),
            ("GET", "/static/rust-ui/assets/app.js", "dioxus-static"),
        ] {
            let response = app
                .clone()
                .oneshot(
                    Request::builder()
                        .method(method)
                        .uri(uri)
                        .body(Body::empty())
                        .expect("request"),
                )
                .await
                .expect("route");
            let bytes = axum::body::to_bytes(response.into_body(), 1 << 10)
                .await
                .expect("body");
            assert_eq!(bytes, expected, "{method} {uri}");
        }
    }
}
