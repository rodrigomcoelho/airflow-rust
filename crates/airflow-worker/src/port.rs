//! Decode the `execute_workload` frame the native scheduler publishes.
//!
//! Source: `providers/celery/.../celery_executor_utils.py:239-275` (envelope, base64, JSON tuple)
//! and `airflow-core/.../executors/workloads/task.py:34-146` (the `ExecuteTask` payload, which
//! `airflow_executor::Workload` mirrors). The captured frame is `harness/executor/reference-frame.json`.

use base64::Engine;
use base64::engine::general_purpose::STANDARD;
use serde_json::Value;

#[derive(Debug)]
pub enum DecodeError {
    Missing(&'static str),
    Base64(String),
    Json(String),
    NotATuple(usize),
    Args(String),
}

impl std::fmt::Display for DecodeError {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            DecodeError::Missing(field) => write!(formatter, "missing field {field}"),
            DecodeError::Base64(err) => write!(formatter, "body is not base64: {err}"),
            DecodeError::Json(err) => write!(formatter, "body is not JSON: {err}"),
            DecodeError::NotATuple(length) => {
                write!(formatter, "kombu message has {length} parts, expected 3")
            }
            DecodeError::Args(err) => write!(formatter, "workload payload is invalid: {err}"),
        }
    }
}

impl std::error::Error for DecodeError {}

/// Envelope → workload JSON string: `body` (base64 of `[[workload_json], {}, {embed}]`) → `args[0]`.
pub fn decode_payload(envelope: &Value) -> Result<String, DecodeError> {
    let body = envelope
        .get("body")
        .and_then(Value::as_str)
        .ok_or(DecodeError::Missing("body"))?;
    let bytes = STANDARD
        .decode(body)
        .map_err(|err| DecodeError::Base64(err.to_string()))?;
    let message: Value =
        serde_json::from_slice(&bytes).map_err(|err| DecodeError::Json(err.to_string()))?;
    let parts = message
        .as_array()
        .ok_or(DecodeError::Json("message is not an array".to_string()))?;
    if parts.len() != 3 {
        return Err(DecodeError::NotATuple(parts.len()));
    }
    let args = parts[0]
        .as_array()
        .ok_or(DecodeError::Args("args is not a list".to_string()))?;
    args.first()
        .and_then(Value::as_str)
        .map(str::to_string)
        .ok_or(DecodeError::Args("args[0] is not a string".to_string()))
}

/// Envelope → workload: `decode_payload` then the `ExecuteTask` DTO.
pub fn decode_envelope(envelope: &Value) -> Result<airflow_executor::Workload, DecodeError> {
    let payload = decode_payload(envelope)?;
    serde_json::from_str(&payload).map_err(|err| DecodeError::Args(err.to_string()))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn decodes_the_captured_frame() {
        let fixture: Value = serde_json::from_str(include_str!(
            "../../../harness/executor/reference-frame.json"
        ))
        .expect("fixture");
        let workload = decode_envelope(&fixture["outer"]).expect("decode");
        assert_eq!(workload.type_, airflow_executor::WorkloadType::ExecuteTask);
        assert_eq!(workload.ti.task_id, "bash");
        assert_eq!(workload.ti.dag_id, "canary");
        assert_eq!(workload.ti.run_id, "canary_manual_1");
        assert_eq!(workload.dag_rel_path, "canary.py");
        assert_eq!(workload.bundle_info.name, "dags-folder");
    }

    /// W1 live gate: the same envelope travels through the real Redis and decodes.
    #[test]
    #[ignore = "needs the harness Redis on 16379"]
    fn consumes_the_frame_from_redis() {
        let fixture: Value = serde_json::from_str(include_str!(
            "../../../harness/executor/reference-frame.json"
        ))
        .expect("fixture");
        let client = redis::Client::open("redis://localhost:16379/0").expect("client");
        let mut connection = client.get_connection().expect("connection");
        let queue = format!("rust-worker-test-{}", std::process::id());
        let _: i64 = redis::cmd("LPUSH")
            .arg(&queue)
            .arg(fixture["outer"].to_string())
            .query(&mut connection)
            .expect("push");
        let (_, raw): (String, String) = redis::cmd("BRPOP")
            .arg(&queue)
            .arg(1)
            .query(&mut connection)
            .expect("pop");
        let envelope: Value = serde_json::from_str(&raw).expect("envelope");
        let workload = decode_envelope(&envelope).expect("decode");
        assert_eq!(
            workload.ti.id,
            fixture["message"][0][0]
                .as_str()
                .and_then(|payload| serde_json::from_str::<Value>(payload).ok())
                .and_then(|payload| payload["ti"]["id"].as_str().map(str::to_string))
                .expect("fixture ti id")
        );
    }

    #[test]
    fn a_missing_body_is_an_error() {
        assert!(matches!(
            decode_envelope(&serde_json::json!({})),
            Err(DecodeError::Missing("body"))
        ));
    }
}
