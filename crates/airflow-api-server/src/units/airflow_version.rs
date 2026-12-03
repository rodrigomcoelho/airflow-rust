//! Glue from the front door to `airflow-version`.
//!
//! axum answers HEAD with the GET handler, but the 3.4.0 contract answers HEAD with
//! 405 + `Allow: GET` (recorded case `input-038-head-api`). Every other method reaches the
//! method router's fallback and is proxied to the original.

use std::collections::HashMap;

use axum::extract::Request;
use axum::http::{Method, StatusCode, header};
use axum::response::{IntoResponse, Response};

pub async fn handle(_route: &str, _params: HashMap<String, String>, req: Request) -> Response {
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

    (
        [(header::CONTENT_TYPE, "application/json")],
        airflow_version::json(),
    )
        .into_response()
}
