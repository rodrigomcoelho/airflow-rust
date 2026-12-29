mod action_log;
mod api_routes;
mod auth;
mod base_path;
mod error;
mod original;
mod proxy;
mod units;

use std::future::IntoFuture;
use std::net::SocketAddr;
use std::time::Duration;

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
    let port = std::env::var("PORT")
        .ok()
        .and_then(|p| p.parse().ok())
        .unwrap_or(8080);
    // Bound before the child starts, so a taken port fails at once; it listens only when ready.
    let socket = bind(SocketAddr::from(([0, 0, 0, 0], port))).expect("binding the port");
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
    let app = airflow_execution::answer_500_on_panic(app);
    let listener = socket.listen(1024).expect("listening on the port");
    let listener = listener.tap_io(|tcp| {
        let _ = tcp.set_nodelay(true);
    });
    let (lost, mut was_lost) = tokio::sync::oneshot::channel();
    let watched = original.clone();
    let serve = axum::serve(
        listener,
        app.into_make_service_with_connect_info::<SocketAddr>(),
    )
    .with_graceful_shutdown(async move {
        tokio::select! {
            biased;
            () = shutdown_signal() => {
                // Told now, not after the drain: an open stream can outlast the time Docker gives,
                // and the child finishes its own requests on SIGTERM.
                let child = watched.clone();
                tokio::spawn(async move { child.stop().await });
            }
            () = watched.exited() => {
                let _ = lost.send(());
            }
        }
    })
    .into_future();
    // Without its child the front door can only half serve: end, and let the restart policy act.
    // Open requests get a moment to finish.
    tokio::select! {
        result = serve => result.expect("serving"),
        () = async {
            original.exited().await;
            tokio::time::sleep(Duration::from_secs(10)).await;
        } => {}
    }
    if was_lost.try_recv().is_ok() {
        std::process::exit(1);
    }
    original.stop().await;
}

fn bind(address: SocketAddr) -> std::io::Result<tokio::net::TcpSocket> {
    let socket = tokio::net::TcpSocket::new_v4()?;
    // As `TcpListener::bind` does: a restart must not wait for old connections to expire.
    #[cfg(unix)]
    socket.set_reuseaddr(true)?;
    socket.bind(address)?;
    Ok(socket)
}

/// The native Execution API router, unless the unit kill switch is set. If the shared pool cannot
/// connect at startup, keep a lazy pool so requests still retry per connection.
async fn native_execution() -> Option<axum::Router> {
    if !units::execution_enabled() {
        return None;
    }
    let pool: &'static sqlx::PgPool = match airflow_db::pool().await {
        Some(pool) => pool,
        None => match airflow_db::lazy_pool() {
            Ok(pool) => pool,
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
