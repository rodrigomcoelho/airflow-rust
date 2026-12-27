mod action_log;
mod api_routes;
mod auth;
mod base_path;
mod error;
mod original;
mod proxy;
mod units;

use std::net::SocketAddr;

use axum::serve::ListenerExt;
use original::shutdown_signal;

#[tokio::main]
async fn main() {
    // One probe at start: with no hook registered nothing else changes, and a failed probe is
    // fatal here, not in the middle of a request.
    if let Err(err) = airflow_dags::ti_mutation::initialize().await {
        eprintln!("airflow-api-server: task_instance_mutation_hook: {err}");
        std::process::exit(1);
    }
    original::report_fallbacks();
    if let Some(pool) = airflow_db::pool().await
        && let Err(err) = airflow_db::sync_fab_permissions(pool).await
    {
        eprintln!("airflow: syncing FAB permissions: {err}");
    }
    units::init_ui();
    let original = original::Original::start().await;
    if airflow_dags::metadata_native() {
        airflow_dags::metadata::preload().await;
    }
    units::init_i18n().await;
    let execution = native_execution().await;
    let app = base_path::mount(
        units::app_with_execution(original.clone(), execution),
        &base_path::root_path(),
    );
    let port = std::env::var("PORT")
        .ok()
        .and_then(|p| p.parse().ok())
        .unwrap_or(8080);
    let listener = tokio::net::TcpListener::bind(SocketAddr::from(([0, 0, 0, 0], port)))
        .await
        .expect("binding the port");
    let listener = listener.tap_io(|tcp| {
        let _ = tcp.set_nodelay(true);
    });
    axum::serve(
        listener,
        app.into_make_service_with_connect_info::<SocketAddr>(),
    )
    .with_graceful_shutdown(shutdown_signal())
    .await
    .expect("serving");
    original.stop();
}

/// The native Execution API router, unless the unit kill switch is set. If the shared pool cannot
/// connect at startup, keep a lazy pool so requests still retry per connection.
async fn native_execution() -> Option<axum::Router> {
    if !units::execution_enabled() {
        return None;
    }
    let pool: &'static sqlx::PgPool = match airflow_db::pool().await {
        Some(pool) => pool,
        None => match airflow_db::pool_options().and_then(|options| {
            options
                .connect_lazy(&airflow_db::database_url())
                .map_err(|err| err.to_string())
        }) {
            Ok(pool) => Box::leak(Box::new(pool)),
            Err(err) => {
                eprintln!("airflow-api-server: invalid database settings for execution API: {err}");
                return None;
            }
        },
    };
    Some(airflow_execution::router(
        pool,
        airflow_execution::refresh_from_config(),
    ))
}
