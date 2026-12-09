//! Backfill responses for the Dag backfills tab (RT-09).
//!
//! Sources: `airflow-core/src/airflow/api_fastapi/core_api/datamodels/backfills.py`
//! (`BackfillResponse`, `BackfillCollectionResponse`, `BackfillDagRunResponse`,
//! `BackfillDagRunCollectionResponse`, `BackfillPostBody`, `DryRunBackfillResponse`,
//! `DryRunBackfillCollectionResponse`) of Apache Airflow 3.4.0. Field order and wire names match
//! the serializers, so a payload from the REST route and one from the UI BFF are interchangeable.

use serde::{Deserialize, Serialize};
use serde_json::Value;

/// `BackfillResponse` (`datamodels/backfills.py:73-85`). The API serializes a nullable
/// `is_paused` column as `false`; this DTO carries the resolved boolean.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct BackfillResponse {
    pub id: i32,
    pub dag_id: String,
    pub from_date: String,
    pub to_date: String,
    pub dag_run_conf: Option<Value>,
    pub is_paused: bool,
    pub reprocess_behavior: String,
    pub max_active_runs: i32,
    pub created_at: String,
    pub completed_at: Option<String>,
    pub updated_at: String,
    pub dag_display_name: String,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct BackfillCollection {
    pub backfills: Vec<BackfillResponse>,
    pub total_entries: i64,
}

/// `BackfillDagRunResponse` (`datamodels/backfills.py:87-99`).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct BackfillDagRunResponse {
    pub id: i32,
    pub backfill_id: i32,
    pub dag_id: String,
    pub dag_run_id: Option<String>,
    pub logical_date: Option<String>,
    pub partition_key: Option<String>,
    pub sort_ordinal: i32,
    pub exception_reason: Option<String>,
    pub dag_run_state: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct BackfillDagRunCollection {
    pub backfill_dag_runs: Vec<BackfillDagRunResponse>,
    pub total_entries: i64,
}

/// `BackfillPostBody` (`datamodels/backfills.py:29-57`).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct BackfillPostBody {
    pub dag_id: String,
    pub from_date: String,
    pub to_date: String,
    #[serde(default)]
    pub run_backwards: bool,
    #[serde(default)]
    pub dag_run_conf: Option<Value>,
    #[serde(default = "default_reprocess_behavior")]
    pub reprocess_behavior: String,
    #[serde(default = "default_max_active_runs")]
    pub max_active_runs: i32,
    #[serde(default)]
    pub run_on_latest_version: Option<bool>,
    #[serde(default)]
    pub drain_dag: bool,
}

fn default_reprocess_behavior() -> String {
    "none".to_string()
}

fn default_max_active_runs() -> i32 {
    10
}

/// `DryRunBackfillResponse` (`datamodels/backfills.py:109-114`).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct DryRunBackfillResponse {
    pub logical_date: Option<String>,
    pub partition_key: Option<String>,
    pub partition_date: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct DryRunBackfillCollection {
    pub backfills: Vec<DryRunBackfillResponse>,
    pub total_entries: i64,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_backfill_round_trips_the_serializer_bytes() {
        let body = concat!(
            r#"{"id":1,"dag_id":"canary","from_date":"2026-01-15T00:00:00Z","#,
            r#""to_date":"2026-01-15T06:00:00Z","dag_run_conf":null,"is_paused":false,"#,
            r#""reprocess_behavior":"none","max_active_runs":10,"#,
            r#""created_at":"2026-01-15T12:00:00Z","completed_at":null,"#,
            r#""updated_at":"2026-01-15T12:00:00Z","dag_display_name":"Canary"}"#
        );
        let backfill: BackfillResponse = serde_json::from_str(body).unwrap();
        assert!(!backfill.is_paused);
        assert_eq!(backfill.dag_display_name, "Canary");
        assert_eq!(serde_json::to_string(&backfill).unwrap(), body);
    }

    #[test]
    fn the_create_body_defaults_match_the_datamodel() {
        let body: BackfillPostBody = serde_json::from_str(
            r#"{"dag_id":"canary","from_date":"2026-01-15T00:00:00Z","to_date":"2026-01-15T06:00:00Z"}"#,
        )
        .unwrap();
        assert_eq!(body.reprocess_behavior, "none");
        assert_eq!(body.max_active_runs, 10);
        assert!(!body.run_backwards);
        assert!(!body.drain_dag);
    }
}
