//! Asset responses shared by the assets page, its create-event dialog and the server side.
//!
//! Sources:
//! - `airflow-core/src/airflow/api_fastapi/core_api/datamodels/assets.py:48-246` (`AssetResponse`
//!   and the nested reference/alias/watcher shapes, `AssetEventResponse`,
//!   `DagRunAssetReference`, `CreateAssetEventsBody`).
//!
//! Field order follows pydantic declaration order: the UI endpoint serializes the same models as
//! the public `/api/v2/assets` routes. `extra` is nullable in the response even though the list
//! route always stores an object.

use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};

/// `DagScheduleAssetReference` (`datamodels/assets.py:48-54`).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct DagScheduleAssetReference {
    pub dag_id: String,
    pub created_at: String,
    pub updated_at: String,
    pub team_name: Option<String>,
}

/// `TaskOutletAssetReference` (`datamodels/assets.py:66-73`).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct TaskOutletAssetReference {
    pub dag_id: String,
    pub task_id: String,
    pub created_at: String,
    pub updated_at: String,
    pub team_name: Option<String>,
}

/// `TaskInletAssetReference` (`datamodels/assets.py:57-64`).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct TaskInletAssetReference {
    pub dag_id: String,
    pub task_id: String,
    pub created_at: String,
    pub updated_at: String,
}

/// `AssetAliasResponse` (`datamodels/assets.py:166-171`).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct AssetAliasResponse {
    pub id: i32,
    pub name: String,
    pub group: String,
}

/// `AssetWatcherResponse` (`datamodels/assets.py:83-88`). `created_date` comes from the trigger
/// row, not the watcher row.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct AssetWatcherResponse {
    pub name: String,
    pub trigger_id: i32,
    pub created_date: String,
}

/// `LastAssetEventResponse` (`datamodels/assets.py:76-80`). The reference always sends an object,
/// with both fields null when the asset has no event.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct LastAssetEventResponse {
    pub id: Option<i32>,
    pub timestamp: Option<String>,
}

/// `AssetResponse` (`datamodels/assets.py:91-156`).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct AssetResponse {
    pub id: i32,
    pub name: String,
    pub uri: String,
    pub group: String,
    pub extra: Option<Value>,
    pub created_at: String,
    pub updated_at: String,
    pub scheduled_dags: Vec<DagScheduleAssetReference>,
    pub producing_tasks: Vec<TaskOutletAssetReference>,
    pub consuming_tasks: Vec<TaskInletAssetReference>,
    pub aliases: Vec<AssetAliasResponse>,
    pub watchers: Vec<AssetWatcherResponse>,
    pub last_asset_event: Option<LastAssetEventResponse>,
}

/// `AssetCollectionResponse` (`datamodels/assets.py:159-163`).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct AssetCollection {
    pub assets: Vec<AssetResponse>,
    pub total_entries: i64,
}

/// `DagRunAssetReference` (`datamodels/assets.py:181-199`).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct DagRunAssetReference {
    pub run_id: String,
    pub dag_id: String,
    pub logical_date: Option<String>,
    pub start_date: Option<String>,
    pub end_date: Option<String>,
    pub state: String,
    pub data_interval_start: Option<String>,
    pub data_interval_end: Option<String>,
    pub partition_key: Option<String>,
    pub triggering: bool,
}

/// `AssetEventResponse` (`datamodels/assets.py:202-223`).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct AssetEventResponse {
    pub id: i32,
    pub asset_id: i32,
    pub uri: Option<String>,
    pub name: Option<String>,
    pub group: Option<String>,
    pub extra: Option<Value>,
    pub source_task_id: Option<String>,
    pub source_dag_id: Option<String>,
    pub source_run_id: Option<String>,
    pub source_map_index: i32,
    pub source_task_instance_id: Option<String>,
    pub source_region_id: Option<String>,
    pub source_region_index: Option<i32>,
    pub created_dagruns: Vec<DagRunAssetReference>,
    pub timestamp: String,
    pub partition_key: Option<String>,
}

/// `CreateAssetEventsBody` (`datamodels/assets.py:256-271`). `extra` defaults to `{}` and the
/// server adds `from_rest_api`; `access_control` is only read with multi-team enabled, which the
/// native capability gate routes to React.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CreateAssetEventBody {
    pub asset_id: i32,
    #[serde(default)]
    pub partition_key: Option<String>,
    #[serde(default)]
    pub extra: Map<String, Value>,
}

impl CreateAssetEventBody {
    /// The stored `extra`: the body plus pydantic's `from_rest_api` marker.
    pub fn stored_extra(&self) -> Value {
        let mut extra = self.extra.clone();
        extra.insert("from_rest_api".to_string(), Value::Bool(true));
        Value::Object(extra)
    }
}

/// `AssetPartitionProducerRunResponse` (`datamodels/ui/assets.py`).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct AssetPartitionProducerRunResponse {
    pub dag_id: String,
    pub run_id: String,
    pub state: String,
    pub start_date: Option<String>,
    pub end_date: Option<String>,
}

/// `AssetPartitionResponse` (`datamodels/ui/assets.py`).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct AssetPartitionResponse {
    pub partition_key: String,
    pub status: String,
    pub last_event_id: Option<i32>,
    pub last_event_timestamp: Option<String>,
    pub last_producer_run: Option<AssetPartitionProducerRunResponse>,
    pub consumer_runs: Vec<DagRunAssetReference>,
}

/// `AssetPartitionStatusCounts` (`datamodels/ui/assets.py`).
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct AssetPartitionStatusCounts {
    pub materialized: i64,
    pub in_progress: i64,
    pub failed: i64,
}

/// `AssetPartitionCollectionResponse` (`datamodels/ui/assets.py`).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct AssetPartitionCollection {
    pub partitions: Vec<AssetPartitionResponse>,
    pub total_entries: i64,
    pub status_counts: AssetPartitionStatusCounts,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn asset_json_matches_the_reference_shape() {
        let asset = AssetResponse {
            id: 1,
            name: "raw".into(),
            uri: "s3://b/raw".into(),
            group: "g".into(),
            extra: Some(serde_json::json!({})),
            created_at: "2026-01-10T09:00:00Z".into(),
            updated_at: "2026-01-10T09:00:00Z".into(),
            scheduled_dags: vec![],
            producing_tasks: vec![TaskOutletAssetReference {
                dag_id: "d".into(),
                task_id: "t".into(),
                created_at: "2026-01-10T09:00:00Z".into(),
                updated_at: "2026-01-10T09:00:00Z".into(),
                team_name: None,
            }],
            consuming_tasks: vec![],
            aliases: vec![],
            watchers: vec![],
            last_asset_event: Some(LastAssetEventResponse {
                id: None,
                timestamp: None,
            }),
        };
        assert_eq!(
            serde_json::to_string(&asset).unwrap(),
            r#"{"id":1,"name":"raw","uri":"s3://b/raw","group":"g","extra":{},"created_at":"2026-01-10T09:00:00Z","updated_at":"2026-01-10T09:00:00Z","scheduled_dags":[],"producing_tasks":[{"dag_id":"d","task_id":"t","created_at":"2026-01-10T09:00:00Z","updated_at":"2026-01-10T09:00:00Z","team_name":null}],"consuming_tasks":[],"aliases":[],"watchers":[],"last_asset_event":{"id":null,"timestamp":null}}"#
        );
    }

    #[test]
    fn create_body_marks_rest_api_events_and_defaults_extra() {
        let body: CreateAssetEventBody =
            serde_json::from_str(r#"{"asset_id":1,"extra":{"a":1}}"#).unwrap();
        assert_eq!(body.partition_key, None);
        assert_eq!(
            body.stored_extra(),
            serde_json::json!({"a": 1, "from_rest_api": true})
        );
        let body: CreateAssetEventBody = serde_json::from_str(r#"{"asset_id":2}"#).unwrap();
        assert_eq!(
            body.stored_extra(),
            serde_json::json!({"from_rest_api": true})
        );
        assert!(serde_json::from_str::<CreateAssetEventBody>(r#"{"asset_id":1,"x":1}"#).is_err());
    }
}
