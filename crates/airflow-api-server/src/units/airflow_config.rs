//! Glue from the front door to `airflow-config`.
//!
//! The reference stack leaves `[api] expose_config` at its default (off), so both config routes
//! answer 403 with the same detail; that is what the recorded cases contain. When an
//! administrator turns `expose_config` on, the front door proxies to the original API server:
//! the response depends on the installed provider packages and on the Python `conf.as_dict`
//! masking rules, which the `/configs` page (RT-27) must see exactly as the reference emits it.

use std::collections::HashMap;

use axum::extract::Request;
use axum::http::{Method, StatusCode, header};
use axum::response::{IntoResponse, Response};

const NOT_EXPOSED: &str = r#"{"detail":"Your Airflow administrator chose not to expose the configuration, most likely for security reasons."}"#;

pub async fn handle(route: &str, params: HashMap<String, String>, req: Request) -> Response {
    // `/api/v2/config/section//option/x` does not match the route in FastAPI: it lands on the
    // catch-all, which answers this hand-written 404.
    if params.values().any(String::is_empty) {
        return (
            StatusCode::NOT_FOUND,
            [(header::CONTENT_TYPE, "application/json")],
            r#"{"error":"API route not found"}"#,
        )
            .into_response();
    }

    if req.method() != Method::GET {
        return (
            StatusCode::METHOD_NOT_ALLOWED,
            [
                (header::ALLOW, "GET"),
                (header::CONTENT_TYPE, "application/json"),
            ],
            r#"{"detail":"Method Not Allowed"}"#,
        )
            .into_response();
    }

    if let Some(response) = crate::auth::require(crate::auth::token(&req)).await {
        return response;
    }
    if let Some(response) = crate::auth::authorize(
        route,
        req.method().as_str(),
        crate::auth::user_id(&req),
        &params,
    )
    .await
    {
        return response;
    }

    (
        StatusCode::FORBIDDEN,
        [(header::CONTENT_TYPE, "application/json")],
        NOT_EXPOSED,
    )
        .into_response()
}

