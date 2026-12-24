//! `[celery] broker_url_cmd` from `airflow.cfg`: `shlex.split` and run without a shell, and a
//! failing command stops the service instead of being ignored.

use std::fs;
use std::path::PathBuf;

#[test]
fn a_file_command_runs_and_a_failing_one_stops() {
    let dir =
        std::env::temp_dir().join(format!("airflow-config-broker-cmd-{}", std::process::id()));
    let _ = fs::remove_dir_all(&dir);
    fs::create_dir_all(&dir).unwrap();
    let cfg: PathBuf = dir.join("airflow.cfg");
    fs::write(
        &cfg,
        "[celery]\nbroker_url_cmd = printf 'redis://file-cmd:6379/2'\n",
    )
    .unwrap();
    let old_config = std::env::var("AIRFLOW_CONFIG").ok();
    let old_url = std::env::var("AIRFLOW__CELERY__BROKER_URL").ok();
    unsafe {
        std::env::set_var("AIRFLOW_CONFIG", &cfg);
        std::env::remove_var("AIRFLOW__CELERY__BROKER_URL");
        std::env::set_var(
            "AIRFLOW__CELERY__BROKER_URL_CMD",
            "printf redis://env-cmd:6379/4",
        );
    }

    assert_eq!(
        airflow_config::celery_broker_url("RUST_TEST_BROKER", "redis://fallback:1/0").unwrap(),
        "redis://env-cmd:6379/4"
    );
    unsafe { std::env::remove_var("AIRFLOW__CELERY__BROKER_URL_CMD") };
    assert_eq!(
        airflow_config::celery_broker_url("RUST_TEST_BROKER", "redis://fallback:1/0").unwrap(),
        "redis://file-cmd:6379/2"
    );

    unsafe { std::env::set_var("AIRFLOW__CELERY__BROKER_URL_CMD", "false") };
    let err =
        airflow_config::celery_broker_url("RUST_TEST_BROKER", "redis://fallback:1/0").unwrap_err();
    assert!(err.contains("exited with"), "{err}");

    unsafe {
        match old_config {
            Some(value) => std::env::set_var("AIRFLOW_CONFIG", value),
            None => std::env::remove_var("AIRFLOW_CONFIG"),
        }
        match old_url {
            Some(value) => std::env::set_var("AIRFLOW__CELERY__BROKER_URL", value),
            None => std::env::remove_var("AIRFLOW__CELERY__BROKER_URL"),
        }
        std::env::remove_var("AIRFLOW__CELERY__BROKER_URL_CMD");
    }
    let _ = fs::remove_dir_all(&dir);
}
