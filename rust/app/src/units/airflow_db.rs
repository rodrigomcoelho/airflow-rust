//! Glue from the front door to `airflow-db`: GET /api/v2/monitor/health.
//!
//! The pool is created once. If the database is unreachable the answer is still 200 with
//! `metadatabase.unhealthy`, which is what `get_airflow_health` does when a query raises.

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

    let health = airflow_db::health(airflow_db::pool().await).await;
    (
        [(header::CONTENT_TYPE, "application/json")],
        health.to_json(),
    )
        .into_response()
}
