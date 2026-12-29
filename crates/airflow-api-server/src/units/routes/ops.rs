//! Routes of the ops family.

use super::super::*;

pub(super) fn router() -> Router<Original> {
    Router::new()
        .route(
            "/api/v2/backfills",
            get(route_38).post(route_102).fallback(original::proxy),
        )
        .route(
            "/api/v2/backfills/dry_run",
            post(route_103).fallback(original::proxy),
        )
        .route(
            "/api/v2/backfills/{backfill_id}",
            get(route_94).fallback(original::proxy),
        )
        .route(
            "/api/v2/backfills/{backfill_id}/dag_runs",
            get(route_95).fallback(original::proxy),
        )
        .route(
            "/api/v2/backfills/{backfill_id}/pause",
            put(route_96).fallback(original::proxy),
        )
        .route(
            "/api/v2/backfills/{backfill_id}/unpause",
            put(route_97).fallback(original::proxy),
        )
        .route(
            "/api/v2/backfills/{backfill_id}/cancel",
            put(route_98).fallback(original::proxy),
        )
        .route("/api/v2/eventLogs", get(route_31).fallback(original::proxy))
        .route(
            "/api/v2/importErrors",
            get(route_30).fallback(original::proxy),
        )
        .route(
            "/api/v2/importErrors/{import_error_id}",
            get(route_90).fallback(original::proxy),
        )
        .route(
            "/api/v2/eventLogs/{event_log_id}",
            get(route_91).fallback(original::proxy),
        )
        .route("/api/v2/jobs", get(route_32).fallback(original::proxy))
}

async fn route_30(State(original): State<Original>, req: Request) -> Response {
    if sent_to_original("AIRFLOW_OPS") {
        return original::proxy(State(original), req).await;
    }
    airflow_ops::handle("GET /api/v2/importErrors", HashMap::new(), req).await
}

async fn route_31(State(original): State<Original>, req: Request) -> Response {
    if sent_to_original("AIRFLOW_OPS") {
        return original::proxy(State(original), req).await;
    }
    airflow_ops::handle("GET /api/v2/eventLogs", HashMap::new(), req).await
}

async fn route_32(State(original): State<Original>, req: Request) -> Response {
    if sent_to_original("AIRFLOW_OPS") {
        return original::proxy(State(original), req).await;
    }
    airflow_ops::handle("GET /api/v2/jobs", HashMap::new(), req).await
}

async fn route_38(State(original): State<Original>, req: Request) -> Response {
    if sent_to_original("AIRFLOW_OPS") {
        return original::proxy(State(original), req).await;
    }
    airflow_ops::handle("GET /api/v2/backfills", HashMap::new(), req).await
}

async fn route_90(State(original): State<Original>, req: Request) -> Response {
    if sent_to_original("AIRFLOW_OPS") {
        return original::proxy(State(original), req).await;
    }
    airflow_ops::handle(
        "GET /api/v2/importErrors/{import_error_id}",
        path_params("/api/v2/importErrors/{import_error_id}", req.uri().path()),
        req,
    )
    .await
}

async fn route_91(State(original): State<Original>, req: Request) -> Response {
    if sent_to_original("AIRFLOW_OPS") {
        return original::proxy(State(original), req).await;
    }
    airflow_ops::handle(
        "GET /api/v2/eventLogs/{event_log_id}",
        path_params("/api/v2/eventLogs/{event_log_id}", req.uri().path()),
        req,
    )
    .await
}

async fn route_94(State(original): State<Original>, req: Request) -> Response {
    if sent_to_original("AIRFLOW_OPS") {
        return original::proxy(State(original), req).await;
    }
    airflow_ops::handle(
        "GET /api/v2/backfills/{backfill_id}",
        path_params("/api/v2/backfills/{backfill_id}", req.uri().path()),
        req,
    )
    .await
}

async fn route_95(State(original): State<Original>, req: Request) -> Response {
    if sent_to_original("AIRFLOW_OPS") {
        return original::proxy(State(original), req).await;
    }
    airflow_ops::handle(
        "GET /api/v2/backfills/{backfill_id}/dag_runs",
        path_params("/api/v2/backfills/{backfill_id}/dag_runs", req.uri().path()),
        req,
    )
    .await
}

async fn route_96(State(original): State<Original>, req: Request) -> Response {
    if sent_to_original("AIRFLOW_OPS") {
        return original::proxy(State(original), req).await;
    }
    airflow_ops::handle(
        "PUT /api/v2/backfills/{backfill_id}/pause",
        path_params("/api/v2/backfills/{backfill_id}/pause", req.uri().path()),
        req,
    )
    .await
}

async fn route_97(State(original): State<Original>, req: Request) -> Response {
    if sent_to_original("AIRFLOW_OPS") {
        return original::proxy(State(original), req).await;
    }
    airflow_ops::handle(
        "PUT /api/v2/backfills/{backfill_id}/unpause",
        path_params("/api/v2/backfills/{backfill_id}/unpause", req.uri().path()),
        req,
    )
    .await
}

async fn route_98(State(original): State<Original>, req: Request) -> Response {
    if sent_to_original("AIRFLOW_OPS") {
        return original::proxy(State(original), req).await;
    }
    airflow_ops::handle(
        "PUT /api/v2/backfills/{backfill_id}/cancel",
        path_params("/api/v2/backfills/{backfill_id}/cancel", req.uri().path()),
        req,
    )
    .await
}

fn raw_body_dag_id(bytes: &[u8]) -> Result<Option<String>, Response> {
    let Ok(serde_json::Value::Object(map)) = serde_json::from_slice::<serde_json::Value>(bytes)
    else {
        return Ok(None);
    };
    match map.get("dag_id") {
        None | Some(serde_json::Value::Null) => Ok(None),
        Some(serde_json::Value::String(value)) => Ok(Some(value.clone())),
        Some(_) => Err(json_response(
            axum::http::StatusCode::BAD_REQUEST,
            r#"{"detail":"'dag_id' must be a string"}"#.to_string(),
        )),
    }
}

fn backfill_error_response(err: ::airflow_ops::BackfillError) -> Response {
    json_response(
        axum::http::StatusCode::from_u16(err.status())
            .unwrap_or(axum::http::StatusCode::INTERNAL_SERVER_ERROR),
        err.body(),
    )
}

/// `POST /api/v2/backfills`: the native create, including reprocessing and the supported body
/// and timetable shapes.
async fn route_102(State(original): State<Original>, req: Request) -> Response {
    if sent_to_original("AIRFLOW_OPS") {
        return original::proxy(State(original), req).await;
    }
    if let Some(response) = crate::auth::require(crate::auth::token(&req)).await {
        return response;
    }
    let caller = crate::auth::caller(&req);
    let user_id = caller.as_ref().and_then(|caller| caller.sub.clone());
    let (parts, body) = req.into_parts();
    let bytes = match axum::body::to_bytes(body, crate::original::MAX_PROXY_BODY).await {
        Ok(bytes) => bytes,
        Err(_) => {
            return json_response(
                axum::http::StatusCode::BAD_REQUEST,
                r#"{"detail":"body too large"}"#.to_string(),
            );
        }
    };
    let query = parts.uri.query().unwrap_or_default().to_string();
    let raw_dag_id = match raw_body_dag_id(&bytes) {
        Ok(dag_id) => dag_id,
        Err(response) => {
            record_create_backfill(&query, &bytes, user_id.as_deref()).await;
            return response;
        }
    };
    if let Some(response) = authorize_backfill_body(raw_dag_id.as_deref(), caller.as_ref()).await {
        record_create_backfill(&query, &bytes, user_id.as_deref()).await;
        return response;
    }
    let create = match ::airflow_ops::parse_create_backfill(&bytes) {
        Ok(create) => create,
        Err(err) => {
            record_create_backfill(&query, &bytes, user_id.as_deref()).await;
            return backfill_error_response(err);
        }
    };
    if create.drain_dag
        && let Some(response) = authorize_drain_dag(&create.dag_id, caller.as_ref()).await
    {
        record_create_backfill(&query, &bytes, user_id.as_deref()).await;
        return response;
    }
    let user_name = crate::action_log::user_display_name(user_id.as_deref())
        .await
        .unwrap_or_default();
    let result = ::airflow_ops::create_backfill(&create, &user_name).await;
    if matches!(&result, Err(::airflow_ops::BackfillError::Unsupported)) {
        // The reference audits proxied requests itself; do not record a second row.
        return original::proxy(State(original), rebuild(&parts, bytes)).await;
    }
    record_create_backfill(&query, &bytes, user_id.as_deref()).await;
    match result {
        Ok(body) => json_response(axum::http::StatusCode::OK, body),
        Err(err) => backfill_error_response(err),
    }
}

async fn record_create_backfill(query: &str, bytes: &[u8], user_id: Option<&str>) {
    crate::action_log::record_parts(
        "create_backfill",
        "POST",
        query,
        &HashMap::new(),
        bytes,
        user_id,
    )
    .await;
}

/// `POST /api/v2/backfills/dry_run`: the same filter without writes and without `action_logging`.
async fn route_103(State(original): State<Original>, req: Request) -> Response {
    if sent_to_original("AIRFLOW_OPS") {
        return original::proxy(State(original), req).await;
    }
    if let Some(response) = crate::auth::require(crate::auth::token(&req)).await {
        return response;
    }
    let caller = crate::auth::caller(&req);
    let (parts, body) = req.into_parts();
    let bytes = match axum::body::to_bytes(body, crate::original::MAX_PROXY_BODY).await {
        Ok(bytes) => bytes,
        Err(_) => {
            return json_response(
                axum::http::StatusCode::BAD_REQUEST,
                r#"{"detail":"body too large"}"#.to_string(),
            );
        }
    };
    let raw_dag_id = match raw_body_dag_id(&bytes) {
        Ok(dag_id) => dag_id,
        Err(response) => return response,
    };
    if let Some(response) = authorize_backfill_body(raw_dag_id.as_deref(), caller.as_ref()).await {
        return response;
    }
    let create = match ::airflow_ops::parse_create_backfill(&bytes) {
        Ok(create) => create,
        Err(err) => return backfill_error_response(err),
    };
    match ::airflow_ops::dry_run_backfill(&create).await {
        Ok(body) => json_response(axum::http::StatusCode::OK, body),
        Err(::airflow_ops::BackfillError::Unsupported) => {
            original::proxy(State(original), rebuild(&parts, bytes)).await
        }
        Err(err) => backfill_error_response(err),
    }
}

/// `drain_dag=true`: `is_authorized_dag(method="PUT", details=DagDetails(id=dag_id))`.
async fn authorize_drain_dag(
    dag_id: &str,
    caller: Option<&::airflow_auth::Claims>,
) -> Option<Response> {
    let Some(caller) = caller else {
        return Some(json_response(
            axum::http::StatusCode::FORBIDDEN,
            r#"{"detail":"Forbidden"}"#.to_string(),
        ));
    };
    let permissions = match ::airflow_fab::authorize::Permissions::for_claims(caller).await {
        Ok(permissions) => permissions,
        Err(err) => {
            return Some(json_response(
                axum::http::StatusCode::INTERNAL_SERVER_ERROR,
                crate::error::body(&err),
            ));
        }
    };
    if ::airflow_fab::authorize::authorize_dag_or_missing(
        &permissions,
        "PUT",
        Some(dag_id),
        ::airflow_fab::authorize::Entity::None,
    )
    .await
    {
        None
    } else {
        Some(json_response(
            axum::http::StatusCode::FORBIDDEN,
            serde_json::json!({
                "detail": format!("Draining requires permission to edit Dag: {dag_id}")
            })
            .to_string(),
        ))
    }
}

/// `requires_access_backfill(method="POST")`: RUN on the Dag named in the body.
async fn authorize_backfill_body(
    dag_id: Option<&str>,
    caller: Option<&::airflow_auth::Claims>,
) -> Option<Response> {
    let Some(caller) = caller else {
        return Some(json_response(
            axum::http::StatusCode::FORBIDDEN,
            r#"{"detail":"Forbidden"}"#.to_string(),
        ));
    };
    let permissions = match ::airflow_fab::authorize::Permissions::for_claims(caller).await {
        Ok(permissions) => permissions,
        Err(err) => {
            return Some(json_response(
                axum::http::StatusCode::INTERNAL_SERVER_ERROR,
                crate::error::body(&err),
            ));
        }
    };
    if ::airflow_fab::authorize::authorize_dag_or_missing(
        &permissions,
        "POST",
        dag_id,
        ::airflow_fab::authorize::Entity::Run,
    )
    .await
    {
        None
    } else {
        Some(json_response(
            axum::http::StatusCode::FORBIDDEN,
            r#"{"detail":"Forbidden"}"#.to_string(),
        ))
    }
}
