//! Routes of the connections family.

use super::super::*;

pub(super) fn router() -> Router<Original> {
    Router::new()
        .route(
            "/api/v2/connections",
            get(route_29)
                .post(route_46)
                .patch(route_bulk_connections)
                .fallback(original::proxy),
        )
        .route(
            "/api/v2/connections/test",
            get(route_47)
                .post(route_conn_test)
                .patch(route_50)
                .delete(route_48)
                .fallback(original::proxy),
        )
        .route(
            "/api/v2/connections/enqueue-test",
            get(route_connection_test_status)
                .post(route_enqueue_connection_test)
                .patch(route_50)
                .delete(route_48)
                .fallback(original::proxy),
        )
        // The static segment wins, so a connection called `defaults` keeps its methods.
        .route(
            "/api/v2/connections/defaults",
            post(route_default_connections)
                .get(route_47)
                .patch(route_50)
                .delete(route_48)
                .fallback(original::proxy),
        )
        .route(
            "/api/v2/connections/{*connection_id}",
            get(route_47)
                .patch(route_50)
                .delete(route_48)
                .fallback(original::proxy),
        )
        .route(
            "/api/v2/pools/{pool_name}",
            get(route_39)
                .patch(route_49)
                .delete(route_41)
                .fallback(original::proxy),
        )
        .route(
            "/api/v2/pools",
            get(route_27)
                .post(route_40)
                .patch(route_bulk_pools)
                .fallback(original::proxy),
        )
        .route(
            "/api/v2/variables",
            get(route_28)
                .post(route_43)
                .patch(route_bulk_variables)
                .fallback(original::proxy),
        )
        .route(
            "/api/v2/variables/{*variable_key}",
            get(route_42)
                .patch(route_44)
                .delete(route_45)
                .fallback(original::proxy),
        )
}

async fn route_27(State(original): State<Original>, req: Request) -> Response {
    if sent_to_original("AIRFLOW_CONN") {
        return original::proxy(State(original), req).await;
    }
    airflow_conn::handle("GET /api/v2/pools", HashMap::new(), req).await
}

async fn route_28(State(original): State<Original>, req: Request) -> Response {
    if sent_to_original("AIRFLOW_CONN") {
        return original::proxy(State(original), req).await;
    }
    airflow_conn::handle("GET /api/v2/variables", HashMap::new(), req).await
}

async fn route_29(State(original): State<Original>, req: Request) -> Response {
    if sent_to_original("AIRFLOW_CONN") {
        return original::proxy(State(original), req).await;
    }
    airflow_conn::handle("GET /api/v2/connections", HashMap::new(), req).await
}

async fn route_39(State(original): State<Original>, req: Request) -> Response {
    if sent_to_original("AIRFLOW_CONN") {
        return original::proxy(State(original), req).await;
    }
    airflow_conn::handle(
        "GET /api/v2/pools/{pool_name}",
        path_params("/api/v2/pools/{pool_name}", req.uri().path()),
        req,
    )
    .await
}

async fn route_40(State(original): State<Original>, req: Request) -> Response {
    if sent_to_original("AIRFLOW_CONN") {
        return original::proxy(State(original), req).await;
    }
    match airflow_conn::handle_write("POST /api/v2/pools", HashMap::new(), req).await {
        Ok(response) => response,
        Err(request) => original::proxy(State(original), *request).await,
    }
}

async fn route_41(State(original): State<Original>, req: Request) -> Response {
    if sent_to_original("AIRFLOW_CONN") {
        return original::proxy(State(original), req).await;
    }
    let params = path_params("/api/v2/pools/{pool_name}", req.uri().path());
    match airflow_conn::handle_write("DELETE /api/v2/pools/{pool_name}", params, req).await {
        Ok(response) => response,
        Err(request) => original::proxy(State(original), *request).await,
    }
}

async fn route_42(State(original): State<Original>, req: Request) -> Response {
    if sent_to_original("AIRFLOW_CONN") {
        return original::proxy(State(original), req).await;
    }
    let params = path_params("/api/v2/variables/{*variable_key}", req.uri().path());
    airflow_conn::handle("GET /api/v2/variables/{*variable_key}", params, req).await
}

async fn route_43(State(original): State<Original>, req: Request) -> Response {
    if sent_to_original("AIRFLOW_CONN") {
        return original::proxy(State(original), req).await;
    }
    match airflow_conn::handle_write("POST /api/v2/variables", HashMap::new(), req).await {
        Ok(response) => response,
        Err(request) => original::proxy(State(original), *request).await,
    }
}

async fn route_44(State(original): State<Original>, req: Request) -> Response {
    if sent_to_original("AIRFLOW_CONN") {
        return original::proxy(State(original), req).await;
    }
    let params = path_params("/api/v2/variables/{*variable_key}", req.uri().path());
    match airflow_conn::handle_write("PATCH /api/v2/variables/{*variable_key}", params, req).await {
        Ok(response) => response,
        Err(request) => original::proxy(State(original), *request).await,
    }
}

async fn route_45(State(original): State<Original>, req: Request) -> Response {
    if sent_to_original("AIRFLOW_CONN") {
        return original::proxy(State(original), req).await;
    }
    let params = path_params("/api/v2/variables/{*variable_key}", req.uri().path());
    match airflow_conn::handle_write("DELETE /api/v2/variables/{*variable_key}", params, req).await
    {
        Ok(response) => response,
        Err(request) => original::proxy(State(original), *request).await,
    }
}

async fn route_46(State(original): State<Original>, req: Request) -> Response {
    if sent_to_original("AIRFLOW_CONN") {
        return original::proxy(State(original), req).await;
    }
    match airflow_conn::handle_write("POST /api/v2/connections", HashMap::new(), req).await {
        Ok(response) => response,
        Err(request) => original::proxy(State(original), *request).await,
    }
}

async fn route_conn_test(State(original): State<Original>, req: Request) -> Response {
    if sent_to_original("AIRFLOW_CONN") {
        return original::proxy(State(original), req).await;
    }
    match airflow_conn::handle_test_connection(req).await {
        Ok(response) => response,
        Err(request) => original::proxy(State(original), *request).await,
    }
}

async fn route_47(State(original): State<Original>, req: Request) -> Response {
    if sent_to_original("AIRFLOW_CONN") {
        return original::proxy(State(original), req).await;
    }
    let params = path_params("/api/v2/connections/{*connection_id}", req.uri().path());
    airflow_conn::handle("GET /api/v2/connections/{*connection_id}", params, req).await
}

async fn route_48(State(original): State<Original>, req: Request) -> Response {
    if sent_to_original("AIRFLOW_CONN") {
        return original::proxy(State(original), req).await;
    }
    let params = path_params("/api/v2/connections/{*connection_id}", req.uri().path());
    match airflow_conn::handle_write("DELETE /api/v2/connections/{*connection_id}", params, req)
        .await
    {
        Ok(response) => response,
        Err(request) => original::proxy(State(original), *request).await,
    }
}

async fn route_49(State(original): State<Original>, req: Request) -> Response {
    if sent_to_original("AIRFLOW_CONN") {
        return original::proxy(State(original), req).await;
    }
    let params = path_params("/api/v2/pools/{pool_name}", req.uri().path());
    match airflow_conn::handle_write("PATCH /api/v2/pools/{pool_name}", params, req).await {
        Ok(response) => response,
        Err(request) => original::proxy(State(original), *request).await,
    }
}

async fn route_50(State(original): State<Original>, req: Request) -> Response {
    if sent_to_original("AIRFLOW_CONN") {
        return original::proxy(State(original), req).await;
    }
    let params = path_params("/api/v2/connections/{*connection_id}", req.uri().path());
    match airflow_conn::handle_write("PATCH /api/v2/connections/{*connection_id}", params, req)
        .await
    {
        Ok(response) => response,
        Err(request) => original::proxy(State(original), *request).await,
    }
}

async fn route_bulk_pools(State(original): State<Original>, req: Request) -> Response {
    if sent_to_original("AIRFLOW_CONN") {
        return original::proxy(State(original), req).await;
    }
    match airflow_conn::handle_bulk_write("PATCH /api/v2/pools", req).await {
        Ok(response) => response,
        Err(request) => original::proxy(State(original), *request).await,
    }
}

async fn route_bulk_variables(State(original): State<Original>, req: Request) -> Response {
    if sent_to_original("AIRFLOW_CONN") {
        return original::proxy(State(original), req).await;
    }
    match airflow_conn::handle_bulk_write("PATCH /api/v2/variables", req).await {
        Ok(response) => response,
        Err(request) => original::proxy(State(original), *request).await,
    }
}

async fn route_bulk_connections(State(original): State<Original>, req: Request) -> Response {
    if sent_to_original("AIRFLOW_CONN") {
        return original::proxy(State(original), req).await;
    }
    match airflow_conn::handle_bulk_write("PATCH /api/v2/connections", req).await {
        Ok(response) => response,
        Err(request) => original::proxy(State(original), *request).await,
    }
}

async fn route_default_connections(State(original): State<Original>, req: Request) -> Response {
    if sent_to_original("AIRFLOW_CONN") {
        return original::proxy(State(original), req).await;
    }
    airflow_conn::handle_default_connections(req).await
}

async fn route_connection_test_status(State(original): State<Original>, req: Request) -> Response {
    if sent_to_original("AIRFLOW_CONN") {
        return original::proxy(State(original), req).await;
    }
    airflow_conn::handle_connection_test_status(req).await
}

async fn route_enqueue_connection_test(State(original): State<Original>, req: Request) -> Response {
    if write_needs_original("AIRFLOW_CONN", &req) {
        return original::proxy(State(original), req).await;
    }
    airflow_conn::handle_enqueue_connection_test(req).await
}
