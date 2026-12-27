//! Routes of the system family.

use super::super::*;

pub(super) fn router() -> Router<Original> {
    Router::new()
        .route("/api/v2/plugins", get(route_104).fallback(original::proxy))
        .route(
            "/api/v2/plugins/importErrors",
            get(route_plugins_import_errors).fallback(original::proxy),
        )
        .route(
            "/api/v2/providers",
            get(route_105).fallback(original::proxy),
        )
        .route("/api/v2/config", get(route_2).fallback(original::proxy))
        .route(
            "/api/v2/config/section/{section}/option/{option}",
            get(route_3).fallback(original::proxy),
        )
        .route(
            "/api/v2/dagBundles",
            get(route_26).fallback(original::proxy),
        )
        .route(
            "/api/v2/dagBundles/{bundle_name}",
            get(route_dag_bundle).fallback(original::proxy),
        )
        .route(
            "/api/v2/dagBundles/{bundle_name}/files",
            get(route_dag_bundle_files).fallback(original::proxy),
        )
        .route(
            "/api/v2/monitor/health",
            get(route_1).fallback(original::proxy),
        )
        .route("/api/v2/version", get(route_0).fallback(original::proxy))
        .route(
            "/openapi.json",
            get(route_openapi).fallback(original::proxy),
        )
        .route("/docs", get(route_swagger).fallback(original::proxy))
        .route(
            "/docs/oauth2-redirect",
            get(route_oauth2_redirect).fallback(original::proxy),
        )
        .route("/redoc", get(route_redoc).fallback(original::proxy))
}

async fn route_openapi(State(original): State<Original>, req: Request) -> Response {
    if sent_to_original("AIRFLOW_DOCS") {
        return original::proxy(State(original), req).await;
    }
    api_docs::openapi()
}

/// With the pages switched off, the reference has no route and answers like any unknown path.
async fn docs_page(original: Original, req: Request, page: fn() -> Response) -> Response {
    if sent_to_original("AIRFLOW_DOCS") || !api_docs::pages_enabled() {
        return original::proxy(State(original), req).await;
    }
    page()
}

async fn route_swagger(State(original): State<Original>, req: Request) -> Response {
    docs_page(original, req, api_docs::swagger).await
}

async fn route_oauth2_redirect(State(original): State<Original>, req: Request) -> Response {
    docs_page(original, req, api_docs::oauth2_redirect).await
}

async fn route_redoc(State(original): State<Original>, req: Request) -> Response {
    docs_page(original, req, api_docs::redoc).await
}

async fn route_0(State(original): State<Original>, req: Request) -> Response {
    if sent_to_original("AIRFLOW_VERSION") {
        return original::proxy(State(original), req).await;
    }
    airflow_version::handle("GET /api/v2/version", HashMap::new(), req).await
}

async fn route_1(State(original): State<Original>, req: Request) -> Response {
    if sent_to_original("AIRFLOW_DB") {
        return original::proxy(State(original), req).await;
    }
    airflow_db::handle("GET /api/v2/monitor/health", HashMap::new(), req).await
}

async fn route_2(State(original): State<Original>, req: Request) -> Response {
    if sent_to_original("AIRFLOW_CONFIG") || airflow_api_core::config::expose_config() {
        return original::proxy(State(original), req).await;
    }
    airflow_config::handle("GET /api/v2/config", HashMap::new(), req).await
}

async fn route_3(State(original): State<Original>, req: Request) -> Response {
    if sent_to_original("AIRFLOW_CONFIG") || airflow_api_core::config::expose_config() {
        return original::proxy(State(original), req).await;
    }
    airflow_config::handle(
        "GET /api/v2/config/section/{section}/option/{option}",
        path_params(
            "/api/v2/config/section/{section}/option/{option}",
            req.uri().path(),
        ),
        req,
    )
    .await
}

async fn route_26(State(original): State<Original>, req: Request) -> Response {
    if sent_to_original("AIRFLOW_DAGS") {
        return original::proxy(State(original), req).await;
    }
    system::dag_bundles_list(original, req).await
}

async fn route_dag_bundle(State(original): State<Original>, req: Request) -> Response {
    if sent_to_original("AIRFLOW_DAGS") {
        return original::proxy(State(original), req).await;
    }
    let bundle_name = path_params("/api/v2/dagBundles/{bundle_name}", req.uri().path())
        .remove("bundle_name")
        .unwrap_or_default();
    system::dag_bundle(original, bundle_name, req).await
}

async fn route_dag_bundle_files(State(original): State<Original>, req: Request) -> Response {
    if sent_to_original("AIRFLOW_DAGS") {
        return original::proxy(State(original), req).await;
    }
    let bundle_name = path_params("/api/v2/dagBundles/{bundle_name}/files", req.uri().path())
        .remove("bundle_name")
        .unwrap_or_default();
    system::dag_bundle_files(original, bundle_name, req).await
}

fn metadata_params(query: &str) -> Option<(Option<i64>, Option<i64>)> {
    let mut limit = None;
    let mut offset = None;
    for pair in query.split('&').filter(|pair| !pair.is_empty()) {
        let (key, value) = pair.split_once('=').unwrap_or((pair, ""));
        match key {
            "limit" | "offset" => {
                let parsed = value.parse::<i64>().ok().filter(|value| *value >= 0)?;
                if key == "limit" {
                    limit = Some(parsed);
                } else {
                    offset = Some(parsed);
                }
            }
            _ => {}
        }
    }
    Some((limit, offset))
}

async fn metadata_route(
    original: Original,
    req: Request,
    mode: &'static str,
    route: &'static str,
) -> Response {
    if sent_to_original("AIRFLOW_METADATA") || !::airflow_dags::metadata_native() {
        return original::proxy(State(original), req).await;
    }
    if let Some(response) = crate::auth::require(crate::auth::token(&req)).await {
        return response;
    }
    let query = req.uri().query().unwrap_or_default().to_string();
    let (limit, offset) = if mode == "plugins/importErrors" {
        (None, None)
    } else {
        let Some((limit, offset)) = metadata_params(&query) else {
            return original::proxy(State(original), req).await;
        };
        (limit, offset)
    };
    if let Some(response) = crate::auth::authorize(
        route,
        req.method().as_str(),
        crate::auth::caller(&req),
        &HashMap::new(),
    )
    .await
    {
        return response;
    }
    let teams = if mode == "plugins" && simple_auth::multi_team_enabled() {
        let Some(claims) = crate::auth::caller(&req) else {
            return original::proxy(State(original), req).await;
        };
        let Some(user) = ::airflow_auth::simple::User::from_claims(&claims) else {
            return original::proxy(State(original), req).await;
        };
        match simple_auth::teams(&user).await {
            Ok(teams) => teams,
            Err(err) => {
                return json_response(
                    axum::http::StatusCode::INTERNAL_SERVER_ERROR,
                    crate::error::body(&err),
                );
            }
        }
    } else {
        None
    };
    let body = if mode == "plugins" {
        ::airflow_dags::fetch_plugins_metadata(limit, offset, teams.as_deref()).await
    } else {
        ::airflow_dags::fetch_metadata(mode, limit, offset).await
    };
    match body {
        Ok(body) => json_response(axum::http::StatusCode::OK, body),
        Err(err) => json_response(
            axum::http::StatusCode::INTERNAL_SERVER_ERROR,
            crate::error::body(&err),
        ),
    }
}

async fn route_104(State(original): State<Original>, req: Request) -> Response {
    metadata_route(original, req, "plugins", "GET /api/v2/plugins").await
}

async fn route_plugins_import_errors(State(original): State<Original>, req: Request) -> Response {
    metadata_route(
        original,
        req,
        "plugins/importErrors",
        "GET /api/v2/plugins/importErrors",
    )
    .await
}

async fn route_105(State(original): State<Original>, req: Request) -> Response {
    metadata_route(original, req, "providers", "GET /api/v2/providers").await
}
