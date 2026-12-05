//! Server-side integration: the axum router the front door calls and the server functions.
//!
//! The router is intentionally not mounted with `nest`/`merge`: the front door keeps its own
//! fallback and calls this router with `oneshot` only for an owned path or a registered server
//! function. That preserves React for every URL the Dioxus UI does not own yet. See
//! `docs/research/ui-dioxus-fullstack.md` sections 2 and 9.
use std::path::PathBuf;

use dioxus::prelude::*;
use dioxus::server::{DioxusRouterExt, ServeConfig, axum};

use crate::App;

/// The Dioxus router: server functions and the SSR/hydration render handler, with no static
/// assets. The front door serves [`assets_dir`] itself under `/static/rust-ui/`.
pub fn router() -> axum::Router {
    axum::Router::new().serve_api_application(ServeConfig::new(), App)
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

/// Whether `method path` is a registered server function. The dispatcher uses this instead of
/// forwarding every `/ui/api/*` request: the SSR fallback would otherwise answer an unknown
/// server-function path with the app shell and a 200.
///
/// The comparison is exact because every function in this foundation has a literal path. A later
/// server function with a path parameter must extend this match (or be registered under a
/// dedicated prefix) so the dispatcher can still tell it from an unknown path.
pub fn is_server_fn(method: &axum::http::Method, path: &str) -> bool {
    dioxus::server::ServerFunction::collect()
        .iter()
        .any(|function| function.method() == *method && function.path() == path)
}

/// The server-function namespace smoke endpoint. It proves the `/ui/api/` mount without data.
///
/// Mutating server functions must add the same-origin check from the research note (section
/// 2.4) when they land; today every function is a read.
#[get("/ui/api/health")]
pub async fn health() -> Result<String> {
    Ok("ok".to_string())
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::body::Body;
    use axum::http::{Request, StatusCode, header};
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
            ("/dags", "DAGs"),
            ("/dags/canary", "DAG overview"),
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
    async fn unknown_server_functions_are_not_registered() {
        assert!(is_server_fn(&axum::http::Method::GET, "/ui/api/health"));
        assert!(!is_server_fn(&axum::http::Method::GET, "/ui/api/nope"));
        assert!(!is_server_fn(&axum::http::Method::POST, "/ui/api/health"));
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
