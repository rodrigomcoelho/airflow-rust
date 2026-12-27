//! Configuration: the known option inventory and value resolution.

pub mod executor;
pub mod hostname;
pub mod port;

pub use port::{
    LIST_STDERR_HINT, airflow_home, celery_broker_url, get, list_output, missing_line, multi_team,
    parse_bool, secret, seed_default_config, sensitive, serve_requests, source, try_get,
    validate_redis_broker,
};

/// Install the process-wide rustls provider required by `reqwest`'s `rustls-no-provider` feature
/// (enabled by the worker and unified into shared builds).
pub fn ensure_rustls_provider() {
    static INSTALL: std::sync::Once = std::sync::Once::new();
    INSTALL.call_once(|| {
        #[allow(deprecated)]
        let _ = rustls::crypto::ring::default_provider().install_default();
    });
}
