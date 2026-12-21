//! The 3.4.0 UI assets: `/ui` is the SPA shell and `/static` is the dist directory.
//!
//! Sources: `core_api/app.py:172-199` (`StaticFiles(directory=dist, html=True)` under `/static` and
//! the `webapp` catch-all that returns `index.html` for every `/ui` path). The dist comes from the
//! reference image (`airflow/ui/dist`, 24 MB); `RUST_UI_DIST` points at it and without it the
//! route keeps proxying to the original.
//!
//! With `[rust_ui] mode = rust` (the default; `AIRFLOW__RUST_UI__MODE=react` selects the React
//! SPA) the front door additionally serves the Dioxus UI: owned page prefixes go to the Dioxus
//! router in-process, server functions live under `/ui/api/`, and the built client lives under
//! `/static/rust-ui/`. An unauthenticated owned page load redirects to
//! `/api/v2/auth/login?next=...`, and `/ui` plus non-API `/ui/*` render the Rust error page (or
//! redirect to login without a user) instead of the React shell. Every other page keeps the React
//! SPA exactly as in `react` mode; see `docs/research/ui-dioxus-fullstack.md` section 2.

use std::path::{Path, PathBuf};
use std::sync::OnceLock;

use axum::extract::Request;
use axum::http::{Method, StatusCode, header};
use axum::response::{IntoResponse, Response};
use tower::ServiceExt;

use crate::auth;
use crate::base_path::root_path;
use crate::original::Original;

/// `RUST_UI_DIST` when it exists; `None` keeps the original as the answer.
pub fn dist() -> Option<String> {
    let path = std::env::var("RUST_UI_DIST")
        .ok()
        .filter(|value| !value.is_empty())?;
    Path::new(&path).is_dir().then_some(path)
}

pub fn not_found() -> Response {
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
            render_index(&template, &root_path()),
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
    "assets/{asset_id}/partitions",
    "next_run_assets/{dag_id}",
    "auth/menus",
    "auth/me",
    "auth/token",
    "backfills",
    "calendar/{dag_id}",
    "calendar/{dag_id}/deadlines",
    "config",
    "connections/hook_meta",
    "dagBundles/count",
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

/// `/ui` and non-API `/ui/*`: in rust mode render the Rust catch-all error page for a signed user,
/// redirect an anonymous request to login, and proxy unsupported deployments; in react mode serve
/// the React dist or proxy.
pub async fn ui_or_proxy(original: Original, req: Request) -> Response {
    let mode = mode();
    let supported = mode.is_rust() && environment_supported(airflow_config::multi_team());
    let user = if mode.is_rust() {
        auth::user_id(&req)
    } else {
        None
    };
    let dist = if mode.is_rust() { None } else { dist() };
    let router = (mode.is_rust() && supported).then(server_router);
    ui_or_proxy_with(
        UiInputs {
            mode,
            supported,
            user,
            dist: dist.as_deref(),
            router,
        },
        original,
        req,
    )
    .await
}

struct UiInputs<'a> {
    mode: Mode,
    supported: bool,
    user: Option<String>,
    dist: Option<&'a str>,
    router: Option<&'a axum::Router>,
}

async fn ui_or_proxy_with(inputs: UiInputs<'_>, original: Original, req: Request) -> Response {
    if inputs.mode.is_rust() {
        if !inputs.supported {
            return crate::original::proxy(axum::extract::State(original), req).await;
        }
        if inputs.user.is_none() {
            return redirect_to_login(&req);
        }
        return match inputs.router {
            Some(router) => under_base_path(render(router, req).await, &root_path()).await,
            None => not_found(),
        };
    }
    match inputs.dist {
        Some(dist) => index(dist).await,
        None => crate::original::proxy(axum::extract::State(original), req).await,
    }
}

/// Redirects a page request without a logged-in user the way the React interceptor does: the next
/// hop is the API login route with `next=<path-and-query>`, which answers 307 to the FAB login page
/// (`routes/public/auth.py:41-62`). The front door stripped the base path, so `next` gets it back.
fn redirect_to_login(req: &Request) -> Response {
    let next = req
        .uri()
        .path_and_query()
        .map_or("/", |path_and_query| path_and_query.as_str());
    (
        StatusCode::TEMPORARY_REDIRECT,
        [(
            header::LOCATION,
            ::airflow_ui::data::login_redirect_url(&::airflow_ui::base_path::with_base(next)),
        )],
    )
        .into_response()
}

pub async fn static_or_proxy(
    original: Original,
    path: String,
    req: axum::extract::Request,
) -> Response {
    static_or_proxy_with(dist().as_deref(), original, path, req).await
}

async fn static_or_proxy_with(
    dist: Option<&str>,
    original: Original,
    path: String,
    req: axum::extract::Request,
) -> Response {
    if dynamic_translation_path(&path) {
        return crate::original::proxy(axum::extract::State(original), req).await;
    }
    match dist {
        Some(dist) => static_file(Path::new(dist), &path).await,
        None => crate::original::proxy(axum::extract::State(original), req).await,
    }
}

/// Which UI the front door serves for a page URL: the Dioxus app or the original React SPA.
///
/// `[rust_ui] mode` comes from `airflow.cfg`, overridable with `AIRFLOW__RUST_UI__MODE`. `rust`
/// is the default; only `react` opts out, and an unknown value keeps the default after one
/// startup warning.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Mode {
    React,
    Rust,
}

impl Mode {
    pub fn from_config(value: Option<&str>) -> Self {
        match value.map(str::trim) {
            Some(value) if value.eq_ignore_ascii_case("react") => Self::React,
            _ => Self::Rust,
        }
    }

    pub fn is_rust(self) -> bool {
        self == Self::Rust
    }
}

fn warn_invalid_mode(value: Option<&str>) {
    let Some(raw) = value else {
        return;
    };
    let trimmed = raw.trim();
    if trimmed.is_empty()
        || trimmed.eq_ignore_ascii_case("rust")
        || trimmed.eq_ignore_ascii_case("react")
    {
        return;
    }
    static WARNED: OnceLock<()> = OnceLock::new();
    if WARNED.set(()).is_ok() {
        eprintln!(
            "airflow: invalid [rust_ui] mode {raw:?}; valid values are \"rust\" and \"react\"; using \"rust\""
        );
    }
}

pub fn mode() -> Mode {
    let value = airflow_config::get("rust_ui", "mode");
    warn_invalid_mode(value.as_deref());
    Mode::from_config(value.as_deref())
}

/// One Dioxus router for the process. Only built when `rust` mode needs it so `react` mode keeps
/// its startup and memory exactly as before.
fn server_router() -> &'static axum::Router {
    static ROUTER: OnceLock<axum::Router> = OnceLock::new();
    ROUTER.get_or_init(::airflow_ui::server::router)
}

/// Build the Dioxus router at startup to surface a broken `DIOXUS_PUBLIC_PATH` immediately.
pub fn init() {
    ::airflow_ui::base_path::set_base_path(&root_path());
    if mode().is_rust() {
        if ::airflow_ui::server::assets_dir().is_none() {
            eprintln!(
                "airflow: [rust_ui] mode = rust but DIOXUS_PUBLIC_PATH does not contain the dx build; \
                 pages will render without hydration"
            );
        }
        let _ = server_router();
    }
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

/// Point a rendered page or a `dx` script at the deployment root. The build writes absolute
/// `/static/rust-ui/` URLs because it cannot know `[api] base_url`. In a page only the
/// `<head>` and the module script that `dx` puts in the body are rewritten; the rest of the body is
/// user data. The root deployment is returned as it is.
async fn under_base_path(response: Response, root: &str) -> Response {
    let content_type = response.headers().get(header::CONTENT_TYPE);
    let is = |kind: &str| {
        content_type
            .and_then(|value| value.to_str().ok())
            .is_some_and(|value| value.starts_with(kind))
    };
    let html = is("text/html");
    if root == "/" || !(html || is("text/javascript")) {
        return response;
    }
    let (mut parts, body) = response.into_parts();
    let text = match axum::body::to_bytes(body, usize::MAX).await {
        Ok(bytes) => String::from_utf8_lossy(&bytes).into_owned(),
        Err(error) => {
            eprintln!("airflow: the Dioxus UI failed to render: {error}");
            return (StatusCode::INTERNAL_SERVER_ERROR, "Dioxus UI render failed").into_response();
        }
    };
    parts.headers.remove(header::CONTENT_LENGTH);
    let text = if html {
        page_under_root(&text, root)
    } else {
        assets_under_root(&text, root)
    };
    Response::from_parts(parts, text.into())
}

/// How `dx` starts the tag that loads the client, up to its URL.
const MODULE_SCRIPT: &str = r#"<script type="module" async src=""#;

fn assets_under_root(text: &str, root: &str) -> String {
    text.replace("\"/static/rust-ui/", &format!("\"{root}static/rust-ui/"))
        .replace("'/static/rust-ui/", &format!("'{root}static/rust-ui/"))
}

fn page_under_root(page: &str, root: &str) -> String {
    let Some((head, body)) = page.split_once("</head>") else {
        return page.to_string();
    };
    let content = root
        .replace('&', "&amp;")
        .replace('"', "&quot;")
        .replace('<', "&lt;");
    format!(
        "{}<meta name=\"{}\" content=\"{content}\" /></head>{}",
        assets_under_root(head, root),
        ::airflow_ui::base_path::META_NAME,
        body.replace(
            &format!("{MODULE_SCRIPT}/static/rust-ui/"),
            &format!("{MODULE_SCRIPT}{root}static/rust-ui/"),
        ),
    )
}

/// The capability gate from `docs/research/ui-dioxus-fullstack.md` sections 3.5 and 4.4: a
/// deployment the Dioxus UI cannot represent correctly stays on React.
///
/// `core.multi_team` needs a team-aware auth manager: `SimpleAuthManager` is the one whose native
/// authorization, data routes and server functions apply the caller's teams. FAB and every other
/// manager keep the React/original path under multi-team. `units::app_with_execution` gates its
/// data routes on the same pair. A user with per-Dag grants stays native: every server function
/// checks the caller's Dag grants and filters its rows (ADR-117).
fn environment_supported_for(multi_team: bool, simple_auth: bool) -> bool {
    !multi_team || simple_auth
}

fn environment_supported(multi_team: bool) -> bool {
    environment_supported_for(multi_team, ::airflow_auth::simple::enabled())
}

/// The root fallback: an owned page prefix is rendered by Dioxus when the deployment and the
/// caller are supported, an anonymous owned page load redirects to login, and every other path
/// keeps the original answer (the React SPA or a backend proxy).
pub async fn page_or_proxy(original: Original, req: Request) -> Response {
    let mode = mode();
    let supported = mode.is_rust() && environment_supported(airflow_config::multi_team());
    let assets_dir = if mode.is_rust() && req.method() == Method::GET {
        ::airflow_ui::server::assets_dir()
    } else {
        None
    };
    let caller = if mode.is_rust() {
        auth::caller(&req)
    } else {
        None
    };
    let user = caller.as_ref().and_then(|caller| caller.sub.clone());
    let capability_allowed = mode.is_rust()
        && req.method() == Method::GET
        && ::airflow_ui::route_ownership::owned(req.uri().path())
        && supported;
    let router = (mode.is_rust() && supported).then(server_router);
    page_or_proxy_with(
        PageInputs {
            mode,
            supported,
            user,
            capability_allowed,
            assets_dir: assets_dir.as_deref(),
            router,
        },
        original,
        req,
    )
    .await
}

struct PageInputs<'a> {
    mode: Mode,
    supported: bool,
    user: Option<String>,
    capability_allowed: bool,
    assets_dir: Option<&'a Path>,
    router: Option<&'a axum::Router>,
}

async fn page_or_proxy_with(inputs: PageInputs<'_>, original: Original, req: Request) -> Response {
    if inputs.mode.is_rust()
        && req.method() == Method::GET
        && let Some(dir) = inputs.assets_dir
        && let Some(file) = dx_asset_file(dir, req.uri().path())
    {
        return static_file(dir, &file).await;
    }
    if inputs.mode.is_rust()
        && req.method() == Method::GET
        && ::airflow_ui::route_ownership::owned(req.uri().path())
    {
        match &inputs.user {
            None => {
                if inputs.supported {
                    return redirect_to_login(&req);
                }
            }
            Some(_) => {
                if inputs.supported
                    && inputs.capability_allowed
                    && let Some(router) = inputs.router
                {
                    return under_base_path(render(router, req).await, &root_path()).await;
                }
            }
        }
    }
    crate::original::proxy(axum::extract::State(original), req).await
}

/// `/ui/api/*`: Dioxus server functions. In `react` mode no such namespace exists upstream, so a
/// GET keeps today's answer (the SPA shell) and the other methods keep proxying.
pub async fn ui_api_or_react(original: Original, req: Request) -> Response {
    if mode().is_rust() {
        if ::airflow_ui::server::is_server_fn(req.method(), req.uri().path()) {
            return render(server_router(), req).await;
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
        return under_base_path(static_file(&dir, &path).await, &root_path()).await;
    }
    static_or_proxy(original, format!("rust-ui/{path}"), req).await
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn ui_api_paths_are_not_the_spa() {
        for path in [
            "assets/920002/partitions",
            "config",
            "dagBundles/count",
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
    fn mode_defaults_to_rust_and_only_react_opts_out() {
        assert_eq!(Mode::from_config(None), Mode::Rust);
        assert_eq!(Mode::from_config(Some("")), Mode::Rust);
        assert_eq!(Mode::from_config(Some("   ")), Mode::Rust);
        assert_eq!(Mode::from_config(Some("rust")), Mode::Rust);
        assert_eq!(Mode::from_config(Some("Rust")), Mode::Rust);
        assert_eq!(Mode::from_config(Some(" rust ")), Mode::Rust);
        assert_eq!(Mode::from_config(Some("react")), Mode::React);
        assert_eq!(Mode::from_config(Some(" REACT ")), Mode::React);
        // Unknown values keep the default; `mode()` warns once at startup.
        assert_eq!(Mode::from_config(Some("rus")), Mode::Rust);
        assert_eq!(Mode::from_config(Some("rusty")), Mode::Rust);
        assert_eq!(Mode::from_config(Some("reactt")), Mode::Rust);
    }

    #[tokio::test]
    async fn a_base_path_rewrites_the_page_head_and_the_scripts() {
        let send = |kind: &'static str, body: &'static str, root: &'static str| async move {
            let response = ([(header::CONTENT_TYPE, kind)], body).into_response();
            let response = under_base_path(response, root).await;
            let bytes = axum::body::to_bytes(response.into_body(), 1 << 20)
                .await
                .expect("body");
            String::from_utf8(bytes.to_vec()).expect("utf-8")
        };
        let page = r#"<head><link href="/static/rust-ui/a.js"></head><body><img src="/static/rust-ui/user.png"><script type="module" async src="/static/rust-ui/a.js"></script></body>"#;
        let script = r#"init("/static/rust-ui/a.wasm")"#;

        assert_eq!(send("text/html; charset=utf-8", page, "/").await, page);
        assert_eq!(
            send("text/html; charset=utf-8", page, "/airflow/").await,
            r#"<head><link href="/airflow/static/rust-ui/a.js"><meta name="airflow-base-path" content="/airflow/" /></head><body><img src="/static/rust-ui/user.png"><script type="module" async src="/airflow/static/rust-ui/a.js"></script></body>"#
        );
        assert_eq!(
            send("text/javascript; charset=utf-8", script, "/airflow/").await,
            r#"init("/airflow/static/rust-ui/a.wasm")"#
        );
        assert_eq!(send("text/css", script, "/airflow/").await, script);
    }

    #[test]
    fn only_simple_auth_manager_opens_multi_team() {
        // Without multi-team every deployment stays native.
        assert!(environment_supported_for(false, false));
        assert!(environment_supported_for(false, true));
        // Multi-team opens only with SimpleAuthManager; FAB and every other manager stay closed.
        assert!(environment_supported_for(true, true));
        assert!(!environment_supported_for(true, false));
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

    use std::sync::{Arc, Mutex};

    struct Stub {
        original: Original,
        hits: Arc<Mutex<Vec<String>>>,
        server: tokio::task::JoinHandle<()>,
    }

    impl Drop for Stub {
        fn drop(&mut self) {
            self.server.abort();
        }
    }

    impl Stub {
        async fn start() -> Self {
            let hits = Arc::new(Mutex::new(Vec::new()));
            let recorded = hits.clone();
            let app = axum::Router::new().fallback(move |req: Request| {
                let recorded = recorded.clone();
                async move {
                    recorded
                        .lock()
                        .expect("hits")
                        .push(format!("{} {}", req.method(), req.uri()));
                    (StatusCode::OK, "stub-react-shell")
                }
            });
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
                .await
                .expect("bind");
            let addr = listener.local_addr().expect("addr");
            let server = tokio::spawn(async move {
                let _ = axum::serve(listener, app).await;
            });
            Self {
                original: Original::for_base(format!("http://{addr}")),
                hits,
                server,
            }
        }

        fn hits(&self) -> Vec<String> {
            self.hits.lock().expect("hits").clone()
        }
    }

    fn request(method: &str, uri: &str) -> Request {
        Request::builder()
            .method(method)
            .uri(uri)
            .body(axum::body::Body::empty())
            .expect("request")
    }

    fn temp_tree(tag: &str, files: &[(&str, &str)]) -> PathBuf {
        let root = std::env::temp_dir().join(format!("airflow-ui-{tag}-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&root);
        for (path, content) in files {
            let path = root.join(path);
            if let Some(parent) = path.parent() {
                std::fs::create_dir_all(parent).expect("fixture directories");
            }
            std::fs::write(path, content).expect("fixture file");
        }
        root
    }

    async fn response_text(response: Response) -> String {
        let bytes = axum::body::to_bytes(response.into_body(), 1 << 20)
            .await
            .expect("body");
        String::from_utf8_lossy(&bytes).into_owned()
    }

    fn location(response: &Response) -> String {
        response
            .headers()
            .get(header::LOCATION)
            .and_then(|value| value.to_str().ok())
            .expect("location")
            .to_string()
    }

    fn next_target(location: &str) -> String {
        let (path, query) = location.split_once('?').expect("login query");
        assert_eq!(path, "/api/v2/auth/login");
        form_urlencoded::parse(query.as_bytes())
            .find_map(|(key, value)| (key == "next").then(|| value.into_owned()))
            .expect("next parameter")
    }

    fn page_inputs<'a>(mode: Mode) -> PageInputs<'a> {
        PageInputs {
            mode,
            supported: false,
            user: None,
            capability_allowed: false,
            assets_dir: None,
            router: None,
        }
    }

    #[tokio::test]
    async fn rust_mode_owned_page_without_user_redirects_to_login() {
        let stub = Stub::start().await;
        let uri = "/dags/canary/runs/r?q=a+b&x=100%25&y=a%26b";
        let response = page_or_proxy_with(
            PageInputs {
                mode: Mode::Rust,
                supported: true,
                user: None,
                capability_allowed: false,
                assets_dir: None,
                router: None,
            },
            stub.original.clone(),
            request("GET", uri),
        )
        .await;
        assert_eq!(response.status(), StatusCode::TEMPORARY_REDIRECT);
        assert_eq!(next_target(&location(&response)), uri);
        assert!(
            stub.hits().is_empty(),
            "the original must not serve the page: {:?}",
            stub.hits()
        );
    }

    #[tokio::test]
    async fn rust_mode_owned_page_without_user_proxies_when_deployment_is_unsupported() {
        let stub = Stub::start().await;
        let response = page_or_proxy_with(
            PageInputs {
                mode: Mode::Rust,
                supported: false,
                user: None,
                capability_allowed: false,
                assets_dir: None,
                router: None,
            },
            stub.original.clone(),
            request("GET", "/dags"),
        )
        .await;
        assert_eq!(response.status(), StatusCode::OK);
        assert_eq!(response_text(response).await, "stub-react-shell");
        assert_eq!(stub.hits(), ["GET /dags"]);
    }

    #[tokio::test]
    async fn rust_mode_owned_page_with_denied_capability_stays_on_the_proxy() {
        let stub = Stub::start().await;
        let response = page_or_proxy_with(
            PageInputs {
                mode: Mode::Rust,
                supported: true,
                user: Some("1".into()),
                capability_allowed: false,
                assets_dir: None,
                router: None,
            },
            stub.original.clone(),
            request("GET", "/dags"),
        )
        .await;
        assert_eq!(response.status(), StatusCode::OK);
        assert_eq!(response_text(response).await, "stub-react-shell");
        assert_eq!(stub.hits(), ["GET /dags"]);
    }

    #[tokio::test]
    async fn rust_mode_owned_page_with_allowed_capability_renders_dioxus() {
        let stub = Stub::start().await;
        let router =
            axum::Router::new().fallback(|| async { (StatusCode::OK, "stub-dioxus-page") });
        let response = page_or_proxy_with(
            PageInputs {
                mode: Mode::Rust,
                supported: true,
                user: Some("1".into()),
                capability_allowed: true,
                assets_dir: None,
                router: Some(&router),
            },
            stub.original.clone(),
            request("GET", "/dags"),
        )
        .await;
        assert_eq!(response.status(), StatusCode::OK);
        assert_eq!(response_text(response).await, "stub-dioxus-page");
        assert!(stub.hits().is_empty(), "{:?}", stub.hits());
    }

    #[tokio::test]
    async fn react_mode_owned_page_without_user_proxies_the_react_shell() {
        let stub = Stub::start().await;
        let response = page_or_proxy_with(
            page_inputs(Mode::React),
            stub.original.clone(),
            request("GET", "/dags"),
        )
        .await;
        assert_eq!(response.status(), StatusCode::OK);
        assert_eq!(response_text(response).await, "stub-react-shell");
        assert_eq!(stub.hits(), ["GET /dags"]);
    }

    #[tokio::test]
    async fn rust_mode_owned_page_head_still_proxies() {
        let stub = Stub::start().await;
        let response = page_or_proxy_with(
            PageInputs {
                mode: Mode::Rust,
                supported: true,
                user: None,
                capability_allowed: false,
                assets_dir: None,
                router: None,
            },
            stub.original.clone(),
            request("HEAD", "/dags"),
        )
        .await;
        assert_eq!(response.status(), StatusCode::OK);
        assert_eq!(stub.hits(), ["HEAD /dags"]);
    }

    #[tokio::test]
    async fn rust_mode_serves_exact_dx_assets_before_the_auth_redirect() {
        let dir = temp_tree(
            "dx-unauth",
            &[("assets/focus-trap-dxh123.js", "window.focusTrap = true;")],
        );
        let stub = Stub::start().await;
        let response = page_or_proxy_with(
            PageInputs {
                mode: Mode::Rust,
                supported: true,
                user: None,
                capability_allowed: false,
                assets_dir: Some(&dir),
                router: None,
            },
            stub.original.clone(),
            request("GET", "/assets/focus-trap-dxh123.js"),
        )
        .await;
        assert_eq!(response.status(), StatusCode::OK);
        assert_eq!(response_text(response).await, "window.focusTrap = true;");
        assert!(stub.hits().is_empty(), "{:?}", stub.hits());
        let _ = std::fs::remove_dir_all(dir);
    }

    #[tokio::test]
    async fn rust_mode_ui_paths_without_user_redirect_to_login() {
        let stub = Stub::start().await;
        for uri in ["/ui", "/ui/", "/ui/does/not/exist?x=1"] {
            let response = ui_or_proxy_with(
                UiInputs {
                    mode: Mode::Rust,
                    supported: true,
                    user: None,
                    dist: None,
                    router: None,
                },
                stub.original.clone(),
                request("GET", uri),
            )
            .await;
            assert_eq!(response.status(), StatusCode::TEMPORARY_REDIRECT, "{uri}");
            assert_eq!(next_target(&location(&response)), uri, "{uri}");
        }
        let response = ui_or_proxy_with(
            UiInputs {
                mode: Mode::Rust,
                supported: true,
                user: None,
                dist: None,
                router: None,
            },
            stub.original.clone(),
            request("HEAD", "/ui"),
        )
        .await;
        assert_eq!(response.status(), StatusCode::TEMPORARY_REDIRECT);
        assert_eq!(next_target(&location(&response)), "/ui");
        assert!(stub.hits().is_empty(), "{:?}", stub.hits());
    }

    #[tokio::test]
    async fn rust_mode_ui_paths_render_the_rust_error_page() {
        let stub = Stub::start().await;
        let router = ::airflow_ui::server::router();
        for uri in ["/ui", "/ui/", "/ui/does/not/exist"] {
            let response = ui_or_proxy_with(
                UiInputs {
                    mode: Mode::Rust,
                    supported: true,
                    user: Some("1".into()),
                    dist: None,
                    router: Some(&router),
                },
                stub.original.clone(),
                request("GET", uri),
            )
            .await;
            let status = response.status();
            let body = response_text(response).await;
            assert_eq!(status, StatusCode::OK, "{uri}: {body}");
            assert!(body.contains("airflow-error-card"), "{uri}: {body}");
            assert!(!body.contains("stub-react-shell"), "{uri}: {body}");
        }
        assert!(stub.hits().is_empty(), "{:?}", stub.hits());
    }

    #[tokio::test]
    async fn rust_mode_ui_with_signed_user_and_no_router_answers_404() {
        let dir = temp_tree(
            "rust-ui-no-router",
            &[("index.html", "<div id=\"react-shell\"></div>")],
        );
        let stub = Stub::start().await;
        let response = ui_or_proxy_with(
            UiInputs {
                mode: Mode::Rust,
                supported: true,
                user: Some("1".into()),
                dist: dir.to_str(),
                router: None,
            },
            stub.original.clone(),
            request("GET", "/ui"),
        )
        .await;
        assert_eq!(response.status(), StatusCode::NOT_FOUND);
        let body = response_text(response).await;
        assert_eq!(body, r#"{"detail":"Not Found"}"#);
        assert!(!body.contains("react-shell"));
        assert!(stub.hits().is_empty(), "{:?}", stub.hits());
        let _ = std::fs::remove_dir_all(dir);
    }

    #[tokio::test]
    async fn rust_mode_ui_paths_proxy_when_deployment_is_unsupported() {
        let stub = Stub::start().await;
        for user in [None, Some("1".to_string())] {
            let response = ui_or_proxy_with(
                UiInputs {
                    mode: Mode::Rust,
                    supported: false,
                    user,
                    dist: Some("/unused-react-dist"),
                    router: None,
                },
                stub.original.clone(),
                request("GET", "/ui/does/not/exist"),
            )
            .await;
            assert_eq!(response.status(), StatusCode::OK);
            assert_eq!(response_text(response).await, "stub-react-shell");
        }
        assert_eq!(
            stub.hits(),
            ["GET /ui/does/not/exist", "GET /ui/does/not/exist"]
        );
    }

    #[tokio::test]
    async fn react_mode_ui_paths_serve_the_react_index() {
        let dir = temp_tree(
            "react-index",
            &[("index.html", "<!doctype html><div id=\"root\"></div>")],
        );
        let stub = Stub::start().await;
        let dist = dir.to_str();
        for uri in ["/ui", "/ui/does/not/exist"] {
            let response = ui_or_proxy_with(
                UiInputs {
                    mode: Mode::React,
                    supported: false,
                    user: None,
                    dist,
                    router: None,
                },
                stub.original.clone(),
                request("GET", uri),
            )
            .await;
            assert_eq!(response.status(), StatusCode::OK, "{uri}");
            let body = response_text(response).await;
            assert!(body.contains("<div id=\"root\"></div>"), "{uri}: {body}");
        }
        assert!(stub.hits().is_empty(), "{:?}", stub.hits());
        let _ = std::fs::remove_dir_all(dir);
    }

    #[tokio::test]
    async fn react_mode_ui_paths_proxy_when_no_dist_is_configured() {
        let stub = Stub::start().await;
        let response = ui_or_proxy_with(
            UiInputs {
                mode: Mode::React,
                supported: false,
                user: None,
                dist: None,
                router: None,
            },
            stub.original.clone(),
            request("GET", "/ui"),
        )
        .await;
        assert_eq!(response.status(), StatusCode::OK);
        assert_eq!(response_text(response).await, "stub-react-shell");
        assert_eq!(stub.hits(), ["GET /ui"]);
    }

    #[tokio::test]
    async fn static_files_stay_native_without_a_user_and_proxy_without_dist() {
        let dir = temp_tree("static-file", &[("pin_32.png", "png-bytes")]);
        let stub = Stub::start().await;
        let response = static_or_proxy_with(
            dir.to_str(),
            stub.original.clone(),
            "pin_32.png".into(),
            request("GET", "/static/pin_32.png"),
        )
        .await;
        assert_eq!(response.status(), StatusCode::OK);
        assert_eq!(response_text(response).await, "png-bytes");
        assert!(stub.hits().is_empty(), "{:?}", stub.hits());

        let response = static_or_proxy_with(
            None,
            stub.original.clone(),
            "pin_32.png".into(),
            request("GET", "/static/pin_32.png"),
        )
        .await;
        assert_eq!(response.status(), StatusCode::OK);
        assert_eq!(response_text(response).await, "stub-react-shell");
        assert_eq!(stub.hits(), ["GET /static/pin_32.png"]);
        let _ = std::fs::remove_dir_all(dir);
    }
}
