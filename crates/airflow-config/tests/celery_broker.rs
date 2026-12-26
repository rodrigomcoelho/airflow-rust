//! `[celery] broker_url` resolution in one process: the file value, the environment and its
//! `_cmd`/`_secret` variants, and the Redis-only check.

use std::fs;
use std::path::PathBuf;

struct Env(&'static str, Option<String>);

impl Env {
    fn set(key: &'static str, value: &str) -> Self {
        let old = std::env::var(key).ok();
        // One test owns these variables in this binary.
        unsafe { std::env::set_var(key, value) };
        Self(key, old)
    }

    fn unset(key: &'static str) -> Self {
        let old = std::env::var(key).ok();
        unsafe { std::env::remove_var(key) };
        Self(key, old)
    }
}

impl Drop for Env {
    fn drop(&mut self) {
        unsafe {
            match &self.1 {
                Some(value) => std::env::set_var(self.0, value),
                None => std::env::remove_var(self.0),
            }
        }
    }
}

#[test]
fn broker_url_precedence_and_the_redis_check() {
    let dir = std::env::temp_dir().join(format!("airflow-config-broker-{}", std::process::id()));
    let _ = fs::remove_dir_all(&dir);
    fs::create_dir_all(&dir).unwrap();
    let cfg: PathBuf = dir.join("airflow.cfg");
    fs::write(&cfg, "[celery]\nbroker_url = redis://file-host:6380/3\n").unwrap();
    let _config = Env::set("AIRFLOW_CONFIG", cfg.to_str().unwrap());
    let _home = Env::set("AIRFLOW_HOME", dir.to_str().unwrap());
    let _url = Env::unset("AIRFLOW__CELERY__BROKER_URL");
    let _cmd = Env::unset("AIRFLOW__CELERY__BROKER_URL_CMD");
    let _secret = Env::unset("AIRFLOW__CELERY__BROKER_URL_SECRET");
    let _override = Env::unset("RUST_TEST_BROKER");
    let _ssl = Env::unset("AIRFLOW__CELERY__SSL_ACTIVE");
    let _cert = Env::unset("AIRFLOW__CELERY__SSL_CERT");
    let _prefix = Env::unset("AIRFLOW__CELERY_BROKER_TRANSPORT_OPTIONS__GLOBAL_KEYPREFIX");

    assert_eq!(
        airflow_config::celery_broker_url("RUST_TEST_BROKER", "redis://fallback:1/0").unwrap(),
        "redis://file-host:6380/3"
    );

    let url = Env::set("AIRFLOW__CELERY__BROKER_URL", "redis://env-host:6379/1");
    assert_eq!(
        airflow_config::celery_broker_url("RUST_TEST_BROKER", "redis://fallback:1/0").unwrap(),
        "redis://env-host:6379/1"
    );
    // The environment value comes before the environment `_cmd`.
    let cmd = Env::set(
        "AIRFLOW__CELERY__BROKER_URL_CMD",
        "printf redis://cmd-host:6379/2",
    );
    assert_eq!(
        airflow_config::celery_broker_url("RUST_TEST_BROKER", "redis://fallback:1/0").unwrap(),
        "redis://env-host:6379/1"
    );
    drop(url);
    // The environment `_cmd` comes before the file value.
    assert_eq!(
        airflow_config::celery_broker_url("RUST_TEST_BROKER", "redis://fallback:1/0").unwrap(),
        "redis://cmd-host:6379/2"
    );
    drop(cmd);

    let secret = Env::set("AIRFLOW__CELERY__BROKER_URL_SECRET", "broker-secret-key");
    let err =
        airflow_config::celery_broker_url("RUST_TEST_BROKER", "redis://fallback:1/0").unwrap_err();
    assert!(err.contains("no secrets backend"), "{err}");
    assert!(!err.contains("broker-secret-key"), "{err}");
    drop(secret);

    let override_url = Env::set("RUST_TEST_BROKER", "redis://override-host:6379/0");
    assert_eq!(
        airflow_config::celery_broker_url("RUST_TEST_BROKER", "redis://fallback:1/0").unwrap(),
        "redis://override-host:6379/0"
    );
    drop(override_url);

    let bad = Env::set(
        "AIRFLOW__CELERY__BROKER_URL",
        "amqp://user:hunter2@rabbit:5672/",
    );
    let err =
        airflow_config::celery_broker_url("RUST_TEST_BROKER", "redis://fallback:1/0").unwrap_err();
    assert!(err.contains("amqp"), "{err}");
    assert!(!err.contains("hunter2"), "{err}");
    drop(bad);

    // rediss:// (TLS) is now supported.
    let tls = Env::set("AIRFLOW__CELERY__BROKER_URL", "rediss://redis:6379/0");
    assert!(airflow_config::celery_broker_url("RUST_TEST_BROKER", "redis://fallback:1/0").is_ok());
    drop(tls);

    // TLS parameters in the URL are refused by name, without the URL, password or value.
    for (url, name) in [
        (
            "rediss://:hunter2@h/0?ssl_ca_certs=/private&ssl_cert_reqs=required",
            "ssl_ca_certs, ssl_cert_reqs",
        ),
        (
            "redis://:hunter2@h/0?protocol=3&ssl%5Fkeyfile=/private",
            "ssl_keyfile",
        ),
        ("rediss://u:pa?ssl_hunter2=/private", "ssl_*"),
    ] {
        let _url = Env::set("AIRFLOW__CELERY__BROKER_URL", url);
        let err = airflow_config::celery_broker_url("RUST_TEST_BROKER", "redis://fallback:1/0")
            .unwrap_err();
        assert!(err.contains(&format!("sets {name}:")), "{err}");
        assert!(
            !err.contains("hunter2") && !err.contains("/private"),
            "{err}"
        );
    }

    // ssl_active is now supported (TLS material lives in [celery] ssl_*).
    let ssl = Env::set("AIRFLOW__CELERY__SSL_ACTIVE", "True");
    assert!(airflow_config::celery_broker_url("RUST_TEST_BROKER", "redis://fallback:1/0").is_ok());
    drop(ssl);

    // A leftover certificate with ssl_active off must not stop a plain Redis start.
    let cert = Env::set("AIRFLOW__CELERY__SSL_CERT", "/tmp/leftover.pem");
    assert_eq!(
        airflow_config::celery_broker_url("RUST_TEST_BROKER", "redis://fallback:1/0").unwrap(),
        "redis://file-host:6380/3"
    );
    drop(cert);

    // global_keyprefix is now supported (applied to every broker key).
    let prefix = Env::set(
        "AIRFLOW__CELERY_BROKER_TRANSPORT_OPTIONS__GLOBAL_KEYPREFIX",
        "tenant-",
    );
    assert!(airflow_config::celery_broker_url("RUST_TEST_BROKER", "redis://fallback:1/0").is_ok());
    drop(prefix);

    let _ = fs::remove_dir_all(&dir);
}
