//! Routes of the auth family.

use super::super::*;

pub(super) fn router() -> Router<Original> {
    Router::new()
        .route("/auth/login", any(route_fab_login_no_slash))
        .route(
            "/auth/login/",
            get(route_fab_login)
                .post(route_fab_login)
                .fallback(original::proxy),
        )
        .route(
            "/auth/logout",
            get(route_fab_logout).fallback(original::proxy),
        )
        .route(
            "/auth/logout/",
            get(route_fab_logout_slash).fallback(original::proxy),
        )
        .route(
            "/auth/static/{*path}",
            get(route_fab_static).fallback(original::proxy),
        )
        .route("/auth/", get(route_fab_index).fallback(original::proxy))
        .route(
            "/auth/token",
            get(route_114).post(route_51).fallback(original::proxy),
        )
        .route("/auth/token/cli", post(route_115).fallback(original::proxy))
        .route(
            "/auth/fab/v1/users",
            get(route_fab_api)
                .post(route_fab_api)
                .fallback(original::proxy),
        )
        .route(
            "/auth/fab/v1/users/{username}",
            get(route_fab_api)
                .patch(route_fab_api)
                .delete(route_fab_api)
                .fallback(original::proxy),
        )
        .route(
            "/auth/fab/v1/roles",
            get(route_fab_api)
                .post(route_fab_api)
                .fallback(original::proxy),
        )
        .route(
            "/auth/fab/v1/roles/{name}",
            get(route_fab_api)
                .patch(route_fab_api)
                .delete(route_fab_api)
                .fallback(original::proxy),
        )
        .route(
            "/auth/fab/v1/permissions",
            get(route_fab_api).fallback(original::proxy),
        )
        .route(
            "/auth/token/login",
            get(route_116).fallback(original::proxy),
        )
        .route("/ui/auth/me", get(route_57).fallback(original::proxy))
        .route("/ui/auth/token", post(route_58).fallback(original::proxy))
        .route(
            "/api/v2/auth/login",
            get(route_52).fallback(original::proxy),
        )
        .route(
            "/api/v2/auth/logout",
            get(route_53).fallback(original::proxy),
        )
}

async fn route_fab_login(State(original): State<Original>, req: Request) -> Response {
    if simple_auth_native() {
        return simple_auth::handle_page(original, req).await;
    }
    fab_login::handle_login(original, req).await
}

async fn route_fab_login_no_slash(State(original): State<Original>, req: Request) -> Response {
    if simple_auth_native() {
        return simple_auth::handle_page(original, req).await;
    }
    fab_login::handle_login_no_slash(original, req).await
}

async fn route_fab_logout(State(original): State<Original>, req: Request) -> Response {
    fab_login::handle_logout(original, req).await
}

async fn route_fab_logout_slash(State(original): State<Original>, req: Request) -> Response {
    fab_login::handle_logout_slash(original, req).await
}

async fn route_fab_static(State(original): State<Original>, req: Request) -> Response {
    if simple_auth_native() {
        return simple_auth::handle_static(original, req).await;
    }
    fab_login::handle_static(original, req).await
}

async fn route_fab_index(State(original): State<Original>, req: Request) -> Response {
    if simple_auth_native() {
        return simple_auth::handle_page(original, req).await;
    }
    fab_login::handle_index(original, req).await
}

async fn route_51(State(original): State<Original>, req: Request) -> Response {
    if sent_to_original("AIRFLOW_FAB") {
        return original::proxy(State(original), req).await;
    }
    if ::airflow_auth::simple::enabled() {
        return simple_auth::handle_token(original, req, false).await;
    }
    airflow_fab::handle_login(original, req, false).await
}

async fn route_fab_api(State(original): State<Original>, req: Request) -> Response {
    // Another auth manager does not mount this API: its answer is the original's.
    if sent_to_original("AIRFLOW_FAB") || ::airflow_auth::simple::enabled() {
        return original::proxy(State(original), req).await;
    }
    fab_api::handle(original, req).await
}

/// Whether this is a `SimpleAuthManager` route; another manager's belongs to the original.
fn simple_auth_native() -> bool {
    ::airflow_auth::simple::enabled() && !sent_to_original("AIRFLOW_FAB")
}

async fn route_114(State(original): State<Original>, req: Request) -> Response {
    if !simple_auth_native() {
        return original::proxy(State(original), req).await;
    }
    simple_auth::handle_all_admins_token()
}

async fn route_115(State(original): State<Original>, req: Request) -> Response {
    if sent_to_original("AIRFLOW_FAB") {
        return original::proxy(State(original), req).await;
    }
    if !::airflow_auth::simple::enabled() {
        return airflow_fab::handle_login(original, req, true).await;
    }
    simple_auth::handle_token(original, req, true).await
}

async fn route_116(State(original): State<Original>, req: Request) -> Response {
    if !simple_auth_native() {
        return original::proxy(State(original), req).await;
    }
    simple_auth::handle_all_admins_login(&req)
}

async fn route_52(State(original): State<Original>, req: Request) -> Response {
    if sent_to_original("AIRFLOW_FAB") {
        return original::proxy(State(original), req).await;
    }
    airflow_fab::handle_api_login(req).await
}

async fn route_53(State(original): State<Original>, req: Request) -> Response {
    if sent_to_original("AIRFLOW_FAB") {
        return original::proxy(State(original), req).await;
    }
    airflow_fab::handle_api_logout(req).await
}

async fn route_57(State(original): State<Original>, req: Request) -> Response {
    if sent_to_original("AIRFLOW_FAB") {
        return original::proxy(State(original), req).await;
    }
    airflow_fab::handle_me(req).await
}

async fn route_58(State(original): State<Original>, req: Request) -> Response {
    if sent_to_original("AIRFLOW_FAB") {
        return original::proxy(State(original), req).await;
    }
    airflow_fab::handle_ui_token(req).await
}
