//! `/openapi.json` and the Swagger UI and ReDoc pages over it, as 3.4.1 serves them.
//!
//! The files in `assets/api-docs` are the responses of the reference with the default
//! configuration. Two settings change them: the `[api] base_url` path prefixes every URL, and
//! `[api] fallback_page_limit` is the default of each `limit` parameter.

use axum::http::header;
use axum::response::{IntoResponse, Response};

use crate::base_path::root_path;

const OPENAPI: &str = include_str!("../../assets/api-docs/openapi.json");
const SWAGGER: &str = include_str!("../../assets/api-docs/swagger.html");
const REDOC: &str = include_str!("../../assets/api-docs/redoc.html");
const OAUTH2_REDIRECT: &str = include_str!("../../assets/api-docs/oauth2-redirect.html");

/// `[api] enable_swagger_ui`; without it the reference does not register the pages.
pub(super) fn pages_enabled() -> bool {
    !airflow_config::get("api", "enable_swagger_ui").is_some_and(|value| {
        matches!(
            value.trim().to_ascii_lowercase().as_str(),
            "f" | "false" | "0"
        )
    })
}

pub(super) fn openapi() -> Response {
    let limit = airflow_config::get("api", "fallback_page_limit")
        .and_then(|value| value.trim().parse().ok())
        .unwrap_or(50);
    let body = document(&prefix(), limit);
    ([(header::CONTENT_TYPE, "application/json")], body).into_response()
}

pub(super) fn swagger() -> Response {
    page(SWAGGER)
}

pub(super) fn redoc() -> Response {
    page(REDOC)
}

pub(super) fn oauth2_redirect() -> Response {
    page(OAUTH2_REDIRECT)
}

fn prefix() -> String {
    root_path().trim_end_matches('/').to_string()
}

fn page(template: &str) -> Response {
    (
        [(header::CONTENT_TYPE, "text/html; charset=utf-8")],
        prefixed(template, &prefix()),
    )
        .into_response()
}

fn prefixed(template: &str, prefix: &str) -> String {
    template
        .replace("/openapi.json", &format!("{prefix}/openapi.json"))
        .replace(
            "/docs/oauth2-redirect",
            &format!("{prefix}/docs/oauth2-redirect"),
        )
}

fn document(prefix: &str, limit: i64) -> String {
    let mut body = OPENAPI.replace("\"default\":50,", &format!("\"default\":{limit},"));
    if !prefix.is_empty() {
        // FastAPI adds `servers` after the other keys when it runs under a root path.
        let url = serde_json::Value::from(prefix);
        body.truncate(body.trim_end().len() - 1);
        body.push_str(&format!(",\"servers\":[{{\"url\":{url}}}]}}"));
    }
    body
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_settings_change_only_the_limit_defaults_and_the_urls() {
        assert_eq!(document("", 50), OPENAPI);
        // Every `limit` default of the reference, and nothing else.
        assert_eq!(document("", 7).matches("\"default\":7,").count(), 27);
        let under: serde_json::Value = serde_json::from_str(&document("/airflow", 50)).unwrap();
        assert_eq!(under["servers"][0]["url"], "/airflow");
        assert!(prefixed(SWAGGER, "/airflow").contains("url: '/airflow/openapi.json'"));
        assert!(prefixed(SWAGGER, "/airflow").contains("'/airflow/docs/oauth2-redirect'"));
        assert!(prefixed(REDOC, "/airflow").contains("spec-url=\"/airflow/openapi.json\""));
    }
}
