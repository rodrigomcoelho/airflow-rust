//! The 3.4.0 UI assets: `/ui` is the SPA shell and `/static` is the dist directory.
//!
//! Sources: `core_api/app.py:172-199` (`StaticFiles(directory=dist, html=True)` under `/static` and
//! the `webapp` catch-all that returns `index.html` for every `/ui` path). The dist comes from the
//! reference image (`airflow/ui/dist`, 24 MB); `RUST_UI_DIST` points at it and without it the
//! route keeps proxying to the original.

use std::path::{Path, PathBuf};

use axum::http::{StatusCode, header};
use axum::response::{IntoResponse, Response};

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

pub async fn static_file(dist: &str, raw: &str) -> Response {
    let Some(relative) = safe_path(raw) else {
        return not_found();
    };
    let path = Path::new(dist).join(relative);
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
        Some(dist) => static_file(&dist, &path).await,
        None => crate::original::proxy(axum::extract::State(original), req).await,
    }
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
}
