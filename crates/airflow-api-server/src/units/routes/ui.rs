//! Routes of the ui family.

use super::super::*;

pub(super) fn router() -> Router<Original> {
    Router::new()
        .route("/ui", get(route_59).fallback(original::proxy))
        .route("/ui/teams", get(route_ui_teams).fallback(original::proxy))
        .route(
            "/ui/dashboard/dag_stats",
            get(route_ui_dashboard_dag_stats).fallback(original::proxy),
        )
        .route(
            "/ui/dashboard/historical_metrics_data",
            get(route_ui_dashboard_historical_metrics).fallback(original::proxy),
        )
        .route(
            "/ui/dagBundles/count",
            get(route_ui_dag_bundles_count).fallback(original::proxy),
        )
        .route("/ui/{*path}", get(route_60).fallback(original::proxy))
        .route("/ui/api/{*path}", any(route_111))
        .route("/static/{*path}", get(route_61).fallback(original::proxy))
        .route(
            "/static/rust-ui/{*path}",
            get(route_112).fallback(original::proxy),
        )
}

async fn route_59(State(original): State<Original>, req: Request) -> Response {
    airflow_ui::ui_or_proxy(original, req).await
}

async fn route_ui_teams(State(original): State<Original>, req: Request) -> Response {
    teams::handle_teams(original, req).await
}

async fn route_ui_dashboard_dag_stats(State(original): State<Original>, req: Request) -> Response {
    system::dashboard_dag_stats(original, req).await
}

async fn route_ui_dashboard_historical_metrics(
    State(original): State<Original>,
    req: Request,
) -> Response {
    system::dashboard_historical_metrics(original, req).await
}

async fn route_ui_dag_bundles_count(req: Request) -> Response {
    system::dag_bundles_count(req).await
}

async fn route_60(State(original): State<Original>, req: Request) -> Response {
    // Upstream registers its UI API router before the SPA catch-all, so an API path must never
    // get `index.html`; the front door proxies those to the fallback and only unmatched paths
    // get the shell.
    let path = path_params("/ui/{*path}", req.uri().path())
        .remove("path")
        .unwrap_or_default();
    if airflow_ui::api_path(&path) {
        return original::proxy(State(original), req).await;
    }
    airflow_ui::ui_or_proxy(original, req).await
}

async fn route_61(State(original): State<Original>, req: Request) -> Response {
    let path = path_params("/static/{*path}", req.uri().path())
        .remove("path")
        .unwrap_or_default();
    airflow_ui::static_or_proxy(original, path, req).await
}

async fn route_111(State(original): State<Original>, req: Request) -> Response {
    match ui_writes::dispatch(original.clone(), req).await {
        Ok(response) => response,
        Err(req) => airflow_ui::ui_api_or_react(original, *req).await,
    }
}

async fn route_112(State(original): State<Original>, req: Request) -> Response {
    let path = path_params("/static/rust-ui/{*path}", req.uri().path())
        .remove("path")
        .unwrap_or_default();
    airflow_ui::dioxus_asset_or_react(original, path, req).await
}
