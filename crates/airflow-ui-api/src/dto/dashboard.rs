//! Dashboard response DTOs (`/ui/dashboard/*`, health, import errors, deadlines, asset events).
//!
//! Sources (Apache Airflow 3.4.0):
//! - `airflow-core/src/airflow/api_fastapi/core_api/datamodels/ui/dashboard.py`
//!   (`DashboardDagStatsResponse`, `HistoricalMetricDataResponse`)
//! - `core_api/datamodels/ui/deadline.py` (`DeadlineResponse`)
//! - `core_api/datamodels/import_error.py` (`ImportErrorResponse`)
//! - `core_api/datamodels/plugins.py` (`PluginImportErrorResponse`)
//! - `core_api/datamodels/assets.py` (`AssetEventResponse`, `DagRunAssetReference`)
//! - `core_api/datamodels/health.py` (`HealthResponse`)
//!
//! The server functions return these types so the wasm client can decode them; the server side
//! converts the domain types with `serde_json` instead of a field-by-field copy.

use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};

/// `DashboardDagStatsResponse` (`datamodels/ui/dashboard.py:29-35`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DashboardDagStats {
    pub active_dag_count: i64,
    pub failed_dag_count: i64,
    pub running_dag_count: i64,
    pub queued_dag_count: i64,
}

/// `HistoricalMetricDataResponse` (`datamodels/ui/dashboard.py:38-43`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct HistoricalMetricData {
    pub dag_run_states: BTreeMap<String, i64>,
    pub task_instance_states: BTreeMap<String, i64>,
    pub dag_run_counts_are_lower_bounds: bool,
    pub task_instance_counts_are_lower_bounds: bool,
}

/// `MetaDatabaseHealth`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct MetaDatabaseHealth {
    pub status: String,
}

/// One scheduler replica (`scheduler.instances`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SchedulerInstance {
    pub hostname: Option<String>,
    pub latest_scheduler_heartbeat: Option<String>,
}

/// `SchedulerHealth`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SchedulerHealth {
    pub status: String,
    #[serde(default)]
    pub latest_scheduler_heartbeat: Option<String>,
    #[serde(default)]
    pub detailed_status: Option<String>,
    #[serde(default)]
    pub instances: Option<Vec<SchedulerInstance>>,
}

/// One triggerer replica (`triggerer.instances`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TriggererInstance {
    pub hostname: Option<String>,
    pub latest_triggerer_heartbeat: Option<String>,
    #[serde(default)]
    pub team_names: Vec<String>,
}

/// `TriggererHealth`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TriggererHealth {
    pub status: String,
    #[serde(default)]
    pub latest_triggerer_heartbeat: Option<String>,
    #[serde(default)]
    pub detailed_status: Option<String>,
    #[serde(default)]
    pub instances: Option<Vec<TriggererInstance>>,
}

/// One dag-processor replica (`dag_processor.instances`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DagProcessorInstance {
    pub hostname: Option<String>,
    pub latest_dag_processor_heartbeat: Option<String>,
    #[serde(default)]
    pub bundle_names: Option<serde_json::Value>,
}

/// `DagProcessorHealth`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DagProcessorHealth {
    pub status: String,
    #[serde(default)]
    pub latest_dag_processor_heartbeat: Option<String>,
    #[serde(default)]
    pub detailed_status: Option<String>,
    #[serde(default)]
    pub instances: Option<Vec<DagProcessorInstance>>,
}

/// `GET /api/v2/monitor/health`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct HealthResponse {
    pub metadatabase: MetaDatabaseHealth,
    pub scheduler: SchedulerHealth,
    pub triggerer: TriggererHealth,
    pub dag_processor: DagProcessorHealth,
}

/// `ImportErrorResponse`; `file_token` is a computed field in the reference.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ImportError {
    #[serde(rename = "import_error_id")]
    pub id: i32,
    pub timestamp: String,
    pub filename: String,
    pub source_reference: Option<String>,
    pub bundle_name: Option<String>,
    #[serde(rename = "stack_trace")]
    pub stacktrace: String,
    pub file_token: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ImportErrorCollection {
    pub import_errors: Vec<ImportError>,
    pub total_entries: i64,
}

/// `PluginImportErrorResponse` (`datamodels/plugins.py:224-228`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PluginImportError {
    pub source: String,
    pub error: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PluginImportErrorCollection {
    pub import_errors: Vec<PluginImportError>,
    pub total_entries: i64,
}

/// `DeadlineResponse` (`datamodels/ui/deadline.py:28-45`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Deadline {
    pub id: String,
    pub deadline_time: String,
    pub missed: bool,
    pub created_at: String,
    pub dag_id: String,
    pub dag_run_id: String,
    pub alert_id: Option<String>,
    pub alert_name: Option<String>,
    pub team_name: Option<String>,
    pub callback_id: String,
    pub callback_type: String,
    pub callback_state: Option<String>,
    pub callback_path: Option<String>,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct DeadlineCollection {
    pub deadlines: Vec<Deadline>,
    pub total_entries: i64,
}

/// `DagRunAssetReference` (`datamodels/assets.py:181-199`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DagRunAssetReference {
    pub run_id: String,
    pub dag_id: String,
    #[serde(default)]
    pub logical_date: Option<String>,
    #[serde(default)]
    pub start_date: Option<String>,
    #[serde(default)]
    pub end_date: Option<String>,
    pub state: String,
    #[serde(default)]
    pub data_interval_start: Option<String>,
    #[serde(default)]
    pub data_interval_end: Option<String>,
    #[serde(default)]
    pub partition_key: Option<String>,
    pub triggering: bool,
}

/// `AssetEventResponse` (`datamodels/assets.py:202-230`).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct AssetEvent {
    pub id: i32,
    pub asset_id: i32,
    #[serde(default)]
    pub uri: Option<String>,
    #[serde(default)]
    pub name: Option<String>,
    #[serde(default)]
    pub group: Option<String>,
    #[serde(default)]
    pub extra: Option<serde_json::Value>,
    #[serde(default)]
    pub source_task_id: Option<String>,
    #[serde(default)]
    pub source_dag_id: Option<String>,
    #[serde(default)]
    pub source_run_id: Option<String>,
    #[serde(default)]
    pub source_map_index: i32,
    #[serde(default)]
    pub source_task_instance_id: Option<String>,
    #[serde(default)]
    pub source_region_id: Option<String>,
    #[serde(default)]
    pub source_region_index: Option<i32>,
    pub created_dagruns: Vec<DagRunAssetReference>,
    pub timestamp: String,
    #[serde(default)]
    pub partition_key: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct AssetEventCollection {
    pub asset_events: Vec<AssetEvent>,
    pub total_entries: i64,
}

/// The `total_entries` of the pending HITL collection the Stats card counts.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct HitlPending {
    pub total_entries: i64,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn import_error_uses_the_reference_wire_names() {
        let value = serde_json::to_value(ImportError {
            id: 7,
            timestamp: "2026-01-15T12:00:00Z".into(),
            filename: "broken.py".into(),
            source_reference: None,
            bundle_name: None,
            stacktrace: "Traceback".into(),
            file_token: "token".into(),
        })
        .unwrap();
        assert_eq!(value["import_error_id"], 7);
        assert_eq!(value["stack_trace"], "Traceback");
        assert!(value.get("id").is_none());
    }

    #[test]
    fn health_deserializes_the_native_optional_sections() {
        let health: HealthResponse = serde_json::from_str(
            r#"{"metadatabase":{"status":"healthy"},
                "scheduler":{"status":"unhealthy","latest_scheduler_heartbeat":null,
                             "detailed_status":"down","instances":null},
                "triggerer":{"status":"unhealthy","latest_triggerer_heartbeat":null,
                             "detailed_status":"down","instances":null},
                "dag_processor":{"status":"unhealthy","latest_dag_processor_heartbeat":null,
                                 "detailed_status":"down","instances":null}}"#,
        )
        .unwrap();
        assert_eq!(health.metadatabase.status, "healthy");
        assert_eq!(health.scheduler.detailed_status.as_deref(), Some("down"));
    }
}
