//! `[celery] broker_url` resolution in one process: the file value, then the environment,
//! `_cmd` and `_secret` variants, then the Redis-only check.

use std::fs;
use std::path::PathBuf;

struct Env(&'static str, Option<String>);

impl Env {
    fn set(key: &'static str, value: &str) -> Self {
        let old = std::env::var(key).ok();
        // The test binary is single-threaded for this module: one test owns these variables.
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

    assert_eq!(
        airflow_config::celery_broker_url("RUST_TEST_BROKER", "redis://fallback:1/0").unwrap(),
        "redis://file-host:6380/3"
    );

    let url = Env::set("AIRFLOW__CELERY__BROKER_URL", "redis://env-host:6379/1");
    assert_eq!(
        airflow_config::celery_broker_url("RUST_TEST_BROKER", "redis://fallback:1/0").unwrap(),
        "redis://env-host:6379/1"
    );
    drop(url);

    let cmd = Env::set(
        "AIRFLOW__CELERY__BROKER_URL_CMD",
        "printf redis://cmd-host:6379/2",
    );
    assert_eq!(
        airflow_config::celery_broker_url("RUST_TEST_BROKER", "redis://fallback:1/0").unwrap(),
        "redis://cmd-host:6379/2"
    );
    drop(cmd);

    let secret = Env::set("AIRFLOW__CELERY__BROKER_URL_SECRET", "broker-secret-key");
    assert_eq!(
        airflow_config::celery_broker_url("RUST_TEST_BROKER", "redis://fallback:1/0").unwrap(),
        "redis://file-host:6380/3"
    );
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

    let tls = Env::set("AIRFLOW__CELERY__BROKER_URL", "rediss://redis:6379/0");
    assert_eq!(
        airflow_config::celery_broker_url("RUST_TEST_BROKER", "redis://fallback:1/0").unwrap(),
        "rediss://redis:6379/0"
    );
    drop(tls);

    let _ = fs::remove_dir_all(&dir);
}
