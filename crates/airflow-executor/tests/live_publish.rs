//! Live wire check: publish one `execute_workload` frame to the real Redis and let the Python
//! worker consume it. Ignored by default; run it with the stack up:
//!
//! ```text
//! TI_JSON='{"id":"…",…}' CELERY_TASK_ID=… REDIS_URL=redis://localhost:16379/0 \
//!   cargo test --manifest-path crates/airflow-executor/Cargo.toml --test live_publish -- --ignored --nocapture
//! ```
//!
//! `TI_JSON` is the same projection `TiRef` serialises; `AIRFLOW_CONFIG`/`AIRFLOW_HOME` and the
//! `[api_auth]` secret must point at the stack's configuration.

use airflow_executor::{BundleInfo, TiRef, Workload, WorkloadType, frame, publish, token};

#[tokio::test]
#[ignore = "needs the live Redis and worker"]
async fn publish_one_task() {
    let ti: TiRef = serde_json::from_str(&std::env::var("TI_JSON").expect("TI_JSON"))
        .expect("TI_JSON is a TiRef");
    let task_id = std::env::var("CELERY_TASK_ID").expect("CELERY_TASK_ID");
    let redis = std::env::var("REDIS_URL").unwrap_or_else(|_| "redis://localhost:16379/0".into());
    let queue = std::env::var("QUEUE").unwrap_or_else(|_| "default".into());
    let log_path = std::env::var("LOG_PATH").ok();

    let workload = Workload {
        token: token(&ti, 600).expect("mint"),
        dag_rel_path: std::env::var("DAG_REL_PATH").unwrap_or_else(|_| "canary.py".into()),
        bundle_info: BundleInfo {
            name: std::env::var("BUNDLE").unwrap_or_else(|_| "dags-folder".into()),
            version: None,
            version_data: None,
        },
        log_path,
        ti,
        sentry_integration: "sentry_sdk.integrations.celery.CeleryIntegration".into(),
        type_: WorkloadType::ExecuteTask,
    };
    let frame = frame(&workload, &task_id);
    publish(&redis, &queue, &frame).await.expect("publish");
    println!("published task_id={task_id} queue={queue}");
}
