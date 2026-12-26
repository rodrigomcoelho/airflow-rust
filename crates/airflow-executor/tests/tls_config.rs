//! The `[celery] ssl_*` errors that stop the start. One test: the options are process variables.

use airflow_executor::RedisTls;

fn set(option: &str, value: &str) {
    let name = format!("AIRFLOW__CELERY__{option}");
    // SAFETY: this is the only test of this binary, so no other thread reads the environment.
    unsafe { std::env::set_var(name, value) };
}

fn refused(expected: &str) {
    let err = RedisTls::from_config().unwrap_err();
    assert!(err.contains(expected), "{err}");
}

#[test]
fn bad_tls_options_stop_the_start_with_the_option_name() {
    // SAFETY: as above. No airflow.cfg of the machine may add options.
    unsafe {
        std::env::set_var("AIRFLOW_HOME", "/nonexistent");
        std::env::remove_var("AIRFLOW_CONFIG");
    }
    set("SSL_ACTIVE", "maybe");
    refused("[celery] ssl_active = \"maybe\" is not a boolean");
    set("SSL_ACTIVE", "true");
    set("SSL_MUTUAL_TLS", "maybe");
    refused("[celery] ssl_mutual_tls = \"maybe\" is not a boolean");
    set("SSL_MUTUAL_TLS", "true");
    refused("ssl_cert and/or ssl_key is not set");
    set("SSL_CERT", "/nonexistent/client.crt");
    refused("ssl_cert and/or ssl_key is not set");
    set("SSL_KEY", "/nonexistent/client.key");
    refused("[celery] ssl_cert = \"/nonexistent/client.crt\" cannot be read");
    set(
        "SSL_CERT",
        concat!(env!("CARGO_MANIFEST_DIR"), "/Cargo.toml"),
    );
    refused("[celery] ssl_key = \"/nonexistent/client.key\" cannot be read");
    set("SSL_MUTUAL_TLS", "false");
    set("SSL_CACERT", "/nonexistent/ca.crt");
    refused("[celery] ssl_cacert = \"/nonexistent/ca.crt\" cannot be read");
}
