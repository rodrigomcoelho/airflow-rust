//! Routes of the assets family.

use super::super::*;

pub(super) fn router() -> Router<Original> {
    Router::new()
        .route("/api/v2/assets", get(route_33).fallback(original::proxy))
        .route(
            "/api/v2/assets/aliases",
            get(route_34).fallback(original::proxy),
        )
        .route(
            "/api/v2/assets/aliases/{asset_alias_id}",
            get(route_35).fallback(original::proxy),
        )
        .route(
            "/api/v2/assets/{asset_id}",
            get(route_36).fallback(original::proxy),
        )
        .route(
            "/api/v2/assets/{asset_id}/queuedEvents",
            get(route_37)
                .delete(route_queued_asset_delete)
                .fallback(original::proxy),
        )
        .route(
            "/api/v2/dags/{dag_id}/assets/queuedEvents",
            get(route_queued_dag_events)
                .delete(route_queued_dag_events_delete)
                .fallback(original::proxy),
        )
        .route(
            "/api/v2/dags/{dag_id}/assets/{asset_id}/queuedEvents",
            get(route_queued_dag_asset_events)
                .delete(route_queued_dag_asset_events_delete)
                .fallback(original::proxy),
        )
        .route(
            "/api/v2/assets/events",
            get(route_89)
                .post(route_asset_events_create)
                .fallback(original::proxy),
        )
        .route(
            "/api/v2/dags/{dag_id}/dagRuns/{dag_run_id}/upstreamAssetEvents",
            get(route_88).fallback(original::proxy),
        )
        .route(
            "/api/v2/assets/{asset_id}/materialize",
            post(route_86).fallback(original::proxy),
        )
        .route(
            "/api/v2/assets/{asset_id}/state-store",
            get(route_80).delete(route_81).fallback(original::proxy),
        )
        .route(
            "/api/v2/assets/{asset_id}/state-store/{*key}",
            get(route_82)
                .put(route_83)
                .delete(route_84)
                .fallback(original::proxy),
        )
}

async fn route_33(State(original): State<Original>, req: Request) -> Response {
    if sent_to_original("AIRFLOW_ASSETS") {
        return original::proxy(State(original), req).await;
    }
    airflow_assets::handle("GET /api/v2/assets", HashMap::new(), req).await
}

async fn route_34(State(original): State<Original>, req: Request) -> Response {
    if sent_to_original("AIRFLOW_ASSETS") {
        return original::proxy(State(original), req).await;
    }
    airflow_assets::handle("GET /api/v2/assets/aliases", HashMap::new(), req).await
}

async fn route_35(State(original): State<Original>, req: Request) -> Response {
    if sent_to_original("AIRFLOW_ASSETS") {
        return original::proxy(State(original), req).await;
    }
    airflow_assets::handle(
        "GET /api/v2/assets/aliases/{asset_alias_id}",
        path_params("/api/v2/assets/aliases/{asset_alias_id}", req.uri().path()),
        req,
    )
    .await
}

async fn route_36(State(original): State<Original>, req: Request) -> Response {
    if sent_to_original("AIRFLOW_ASSETS") {
        return original::proxy(State(original), req).await;
    }
    airflow_assets::handle(
        "GET /api/v2/assets/{asset_id}",
        path_params("/api/v2/assets/{asset_id}", req.uri().path()),
        req,
    )
    .await
}

async fn route_37(State(original): State<Original>, req: Request) -> Response {
    if sent_to_original("AIRFLOW_ASSETS") {
        return original::proxy(State(original), req).await;
    }
    airflow_assets::handle(
        "GET /api/v2/assets/{asset_id}/queuedEvents",
        path_params("/api/v2/assets/{asset_id}/queuedEvents", req.uri().path()),
        req,
    )
    .await
}

async fn queued_events_handle(original: Original, route: &'static str, req: Request) -> Response {
    if sent_to_original("AIRFLOW_ASSETS") {
        return original::proxy(State(original), req).await;
    }
    let path = route.split_once(' ').map_or(route, |(_, path)| path);
    airflow_assets::handle(route, path_params(path, req.uri().path()), req).await
}

async fn route_queued_asset_delete(State(original): State<Original>, req: Request) -> Response {
    queued_events_handle(
        original,
        "DELETE /api/v2/assets/{asset_id}/queuedEvents",
        req,
    )
    .await
}

async fn route_queued_dag_events(State(original): State<Original>, req: Request) -> Response {
    queued_events_handle(
        original,
        "GET /api/v2/dags/{dag_id}/assets/queuedEvents",
        req,
    )
    .await
}

async fn route_queued_dag_events_delete(
    State(original): State<Original>,
    req: Request,
) -> Response {
    queued_events_handle(
        original,
        "DELETE /api/v2/dags/{dag_id}/assets/queuedEvents",
        req,
    )
    .await
}

async fn route_queued_dag_asset_events(State(original): State<Original>, req: Request) -> Response {
    queued_events_handle(
        original,
        "GET /api/v2/dags/{dag_id}/assets/{asset_id}/queuedEvents",
        req,
    )
    .await
}

async fn route_queued_dag_asset_events_delete(
    State(original): State<Original>,
    req: Request,
) -> Response {
    queued_events_handle(
        original,
        "DELETE /api/v2/dags/{dag_id}/assets/{asset_id}/queuedEvents",
        req,
    )
    .await
}

async fn route_asset_events_create(State(original): State<Original>, req: Request) -> Response {
    if write_needs_original("AIRFLOW_ASSETS", &req) || has_write_hooks().await {
        return original::proxy(State(original), req).await;
    }
    // A custom partition mapper only runs for an event with a partition key.
    let req = if ::airflow_dags::metadata::custom_partition_mappers().await {
        match without_partition_key(req).await {
            Ok(req) => req,
            Err(req) => return original::proxy(State(original), *req).await,
        }
    } else {
        req
    };
    airflow_assets::handle("POST /api/v2/assets/events", HashMap::new(), req).await
}

/// `Err` when the JSON body names a `partition_key`.
async fn without_partition_key(req: Request) -> Result<Request, Box<Request>> {
    let (parts, body) = req.into_parts();
    // The native handler's own limit is far below this; an unreadable body reaches it empty.
    let bytes = axum::body::to_bytes(body, 16 << 20)
        .await
        .unwrap_or_default();
    let named = serde_json::from_slice::<serde_json::Value>(&bytes)
        .is_ok_and(|body| !body["partition_key"].is_null());
    let req = Request::from_parts(parts, axum::body::Body::from(bytes));
    if named { Err(Box::new(req)) } else { Ok(req) }
}

async fn route_80(State(original): State<Original>, req: Request) -> Response {
    if sent_to_original("AIRFLOW_ASSETS") {
        return original::proxy(State(original), req).await;
    }
    airflow_assets::handle(
        "GET /api/v2/assets/{asset_id}/state-store",
        path_params("/api/v2/assets/{asset_id}/state-store", req.uri().path()),
        req,
    )
    .await
}

async fn route_81(State(original): State<Original>, req: Request) -> Response {
    if sent_to_original("AIRFLOW_ASSETS") {
        return original::proxy(State(original), req).await;
    }
    airflow_assets::handle(
        "DELETE /api/v2/assets/{asset_id}/state-store",
        path_params("/api/v2/assets/{asset_id}/state-store", req.uri().path()),
        req,
    )
    .await
}

async fn route_82(State(original): State<Original>, req: Request) -> Response {
    if sent_to_original("AIRFLOW_ASSETS") {
        return original::proxy(State(original), req).await;
    }
    airflow_assets::handle(
        "GET /api/v2/assets/{asset_id}/state-store/{*key}",
        path_params(
            "/api/v2/assets/{asset_id}/state-store/{*key}",
            req.uri().path(),
        ),
        req,
    )
    .await
}

async fn route_83(State(original): State<Original>, req: Request) -> Response {
    if sent_to_original("AIRFLOW_ASSETS") {
        return original::proxy(State(original), req).await;
    }
    airflow_assets::handle(
        "PUT /api/v2/assets/{asset_id}/state-store/{*key}",
        path_params(
            "/api/v2/assets/{asset_id}/state-store/{*key}",
            req.uri().path(),
        ),
        req,
    )
    .await
}

async fn route_84(State(original): State<Original>, req: Request) -> Response {
    if sent_to_original("AIRFLOW_ASSETS") {
        return original::proxy(State(original), req).await;
    }
    airflow_assets::handle(
        "DELETE /api/v2/assets/{asset_id}/state-store/{*key}",
        path_params(
            "/api/v2/assets/{asset_id}/state-store/{*key}",
            req.uri().path(),
        ),
        req,
    )
    .await
}

async fn route_86(State(original): State<Original>, req: Request) -> Response {
    if sent_to_original("AIRFLOW_DAGS") {
        return original::proxy(State(original), req).await;
    }
    let params = path_params("/api/v2/assets/{asset_id}/materialize", req.uri().path());
    let route = "POST /api/v2/assets/{asset_id}/materialize";
    let admitted = match admitted(route, &params, &req).await {
        Ok(admitted) => admitted,
        Err(response) => return response,
    };
    if admitted
        && let Some(asset_id) = params.get("asset_id").and_then(|id| id.parse::<i32>().ok())
        && let Ok(dags) = ::airflow_dags::dags_write::materializing_dags(asset_id).await
        && let [dag_id] = dags.as_slice()
        && ::airflow_dags::dag_has_unsupported_executor_config(dag_id).await
    {
        return original::proxy(State(original), req).await;
    }
    airflow_dags::handle(route, params, req).await
}

async fn route_88(State(original): State<Original>, req: Request) -> Response {
    if sent_to_original("AIRFLOW_ASSETS") {
        return original::proxy(State(original), req).await;
    }
    airflow_assets::handle(
        "GET /api/v2/dags/{dag_id}/dagRuns/{dag_run_id}/upstreamAssetEvents",
        path_params(
            "/api/v2/dags/{dag_id}/dagRuns/{dag_run_id}/upstreamAssetEvents",
            req.uri().path(),
        ),
        req,
    )
    .await
}

async fn route_89(State(original): State<Original>, req: Request) -> Response {
    if sent_to_original("AIRFLOW_ASSETS") {
        return original::proxy(State(original), req).await;
    }
    let query = req.uri().query().unwrap_or_default().to_string();
    if !::airflow_assets::upstream_events::asset_events_supported(&query) {
        return original::proxy(State(original), req).await;
    }
    airflow_assets::handle("GET /api/v2/assets/events", HashMap::new(), req).await
}
