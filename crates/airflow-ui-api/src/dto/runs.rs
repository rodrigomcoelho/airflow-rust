//! Dag Run and Task Instance records shared by the SSR pages and the server functions.
//!
//! Sources: `airflow-core/src/airflow/api_fastapi/core_api/datamodels/dag_run.py:163-186`,
//! `datamodels/task_instances.py:60-120`, `openapi-gen/requests/types.gen.ts`
//! (`DAGRunResponse`, `TaskInstanceResponse`, `*CollectionResponse`, `BulkResponse`).
//!
//! The list routes (`GET /api/v2/dags/{dag_id}/dagRuns` and `…/taskInstances`) are the public
//! REST contract; the global list pages address them with the `~` every-scope sentinel. The
//! structs keep the wire field names and order, so a server function serializes what the React
//! page receives from the generated service unchanged.

use serde::{Deserialize, Serialize};
use serde_json::Value;

/// `DagVersionResponse` (`datamodels/dag_version.py`): the version a run was created from.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct DagVersionResponse {
    pub id: String,
    pub version_number: i32,
    pub dag_id: String,
    pub bundle_name: Option<String>,
    pub bundle_version: Option<String>,
    pub created_at: Option<String>,
    pub dag_display_name: String,
    pub bundle_url: Option<String>,
}

/// `LoopIterationResponse`: the loop pass a task instance ran in.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct LoopIterationResponse {
    pub loop_id: String,
    pub iteration: i32,
}

/// The public Dag Run record (`DAGRunResponse`). `state` is nullable in the database even though
/// the generated type is non-null, so the DTO keeps the honest `Option`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct DagRunResponse {
    pub dag_run_id: String,
    pub dag_id: String,
    pub logical_date: Option<String>,
    pub queued_at: Option<String>,
    pub start_date: Option<String>,
    pub end_date: Option<String>,
    pub duration: Option<f64>,
    pub data_interval_start: Option<String>,
    pub data_interval_end: Option<String>,
    pub run_after: Option<String>,
    pub last_scheduling_decision: Option<String>,
    pub run_type: String,
    pub state: Option<String>,
    pub triggered_by: Option<String>,
    pub triggering_user_name: Option<String>,
    pub conf: Option<Value>,
    pub note: Option<String>,
    pub dag_versions: Vec<DagVersionResponse>,
    pub bundle_version: Option<String>,
    pub dag_display_name: String,
    pub partition_key: Option<String>,
    pub partition_date: Option<String>,
    pub team_name: Option<String>,
}

/// `DAGRunCollectionResponse`: `total_entries_limit` and the cursors are only populated for
/// cursor pagination.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct DagRunCollection {
    pub dag_runs: Vec<DagRunResponse>,
    pub total_entries: Option<i64>,
    pub total_entries_limit: Option<i64>,
    pub next_cursor: Option<String>,
    pub previous_cursor: Option<String>,
}

impl DagRunCollection {
    /// An empty page, used as the page's loading placeholder.
    pub fn empty() -> Self {
        Self {
            dag_runs: Vec::new(),
            total_entries: None,
            total_entries_limit: None,
            next_cursor: None,
            previous_cursor: None,
        }
    }
}

/// The public Task Instance record (`TaskInstanceResponse`). Optional fields that the reference
/// omits when absent keep `skip_serializing_if`; the rest serialize `null` like pydantic.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct TaskInstanceResponse {
    pub id: String,
    pub task_id: String,
    pub dag_id: String,
    pub dag_run_id: String,
    pub map_index: i32,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub region_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub region_index: Option<i32>,
    pub in_loop: bool,
    #[serde(default)]
    pub loop_iteration: Option<LoopIterationResponse>,
    pub logical_date: Option<String>,
    pub run_after: Option<String>,
    pub start_date: Option<String>,
    pub end_date: Option<String>,
    pub duration: Option<f64>,
    pub state: Option<String>,
    pub try_number: i32,
    pub max_tries: i32,
    pub task_display_name: String,
    pub dag_display_name: String,
    pub hostname: Option<String>,
    pub unixname: Option<String>,
    pub pool: String,
    pub pool_slots: i32,
    pub queue: Option<String>,
    pub priority_weight: Option<i32>,
    pub operator: Option<String>,
    pub operator_name: Option<String>,
    pub queued_when: Option<String>,
    pub scheduled_when: Option<String>,
    pub pid: Option<i32>,
    pub executor: Option<String>,
    #[serde(
        default = "default_executor_config",
        deserialize_with = "deserialize_executor_config"
    )]
    pub executor_config: String,
    pub note: Option<String>,
    pub rendered_map_index: Option<String>,
    #[serde(default)]
    pub rendered_fields: Option<Value>,
    #[serde(default)]
    pub trigger: Option<Value>,
    #[serde(default)]
    pub triggerer_job: Option<Value>,
    #[serde(default)]
    pub dag_version: Option<DagVersionResponse>,
    pub team_name: Option<String>,
    #[serde(default)]
    pub state_reason: Option<String>,
    #[serde(default)]
    pub retry_at: Option<String>,
}

/// `TaskInstanceCollectionResponse`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct TaskInstanceCollection {
    pub task_instances: Vec<TaskInstanceResponse>,
    pub total_entries: Option<i64>,
    pub total_entries_limit: Option<i64>,
    pub next_cursor: Option<String>,
    pub previous_cursor: Option<String>,
}

impl TaskInstanceCollection {
    /// An empty page, used as the page's loading placeholder.
    pub fn empty() -> Self {
        Self {
            task_instances: Vec::new(),
            total_entries: None,
            total_entries_limit: None,
            next_cursor: None,
            previous_cursor: None,
        }
    }
}

/// One entity of a bulk Dag Run write.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct DagRunEntity {
    pub dag_id: String,
    pub dag_run_id: String,
    #[serde(default)]
    pub state: Option<String>,
    #[serde(default)]
    pub note: Option<String>,
}

/// One entity of a bulk Task Instance write.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct TaskInstanceEntity {
    pub dag_id: String,
    pub dag_run_id: String,
    pub task_id: String,
    #[serde(default)]
    pub id: Option<String>,
    #[serde(default)]
    pub map_index: Option<i32>,
    #[serde(default)]
    pub region_id: Option<String>,
    #[serde(default)]
    pub region_index: Option<i32>,
    #[serde(default)]
    pub new_state: Option<String>,
    #[serde(default)]
    pub note: Option<String>,
    #[serde(default)]
    pub include_upstream: bool,
    #[serde(default)]
    pub include_downstream: bool,
    #[serde(default)]
    pub include_future: bool,
    #[serde(default)]
    pub include_past: bool,
}

/// `BulkBody_BulkDAGRunBody_`: the reference sends one `actions` entry whose `action` is
/// `update` or `delete`; the page never creates.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct DagRunBulkRequest {
    pub action: String,
    pub entities: Vec<DagRunEntity>,
    #[serde(default)]
    pub update_mask: Option<Vec<String>>,
}

/// `BulkBody_BulkTaskInstanceBody_` for the same two actions.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct TaskInstanceBulkRequest {
    pub action: String,
    pub entities: Vec<TaskInstanceEntity>,
    #[serde(default)]
    pub update_mask: Option<Vec<String>>,
}

/// One failed entity of a bulk write. The reference's `errors` is an open map; the UI path
/// carries `entity`/`error`, while the REST route's `{"error", "status_code"}` also decodes.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct BulkEntityError {
    /// The identifier the reference echoes in `success`, so `deselectKeys` works.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub entity: Option<String>,
    pub error: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub status_code: Option<u16>,
}

/// `BulkActionResponse` for one action.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct BulkActionResponse {
    #[serde(default)]
    pub success: Vec<String>,
    #[serde(default)]
    pub errors: Vec<BulkEntityError>,
}

/// `BulkResponse`: only the action that ran is present.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct BulkResponse {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub create: Option<BulkActionResponse>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub update: Option<BulkActionResponse>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub delete: Option<BulkActionResponse>,
}

impl BulkResponse {
    pub fn update(response: BulkActionResponse) -> Self {
        Self {
            create: None,
            update: Some(response),
            delete: None,
        }
    }

    pub fn delete(response: BulkActionResponse) -> Self {
        Self {
            create: None,
            update: None,
            delete: Some(response),
        }
    }
}

/// One selected run of `POST /dags/{dag_id}/clearDagRuns`. The URL Dag is `~` for the global
/// page, so every entry names its own Dag (`routes/public/dag_run.py:411-431`).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct DagRunRef {
    #[serde(default)]
    pub dag_id: Option<String>,
    pub dag_run_id: String,
}

/// `BulkDAGRunClearBody` without the partition selectors (the page never sends them).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct DagRunClearRequest {
    pub dag_runs: Vec<DagRunRef>,
    pub dry_run: bool,
    #[serde(default)]
    pub only_failed: bool,
    #[serde(default)]
    pub only_new: bool,
    #[serde(default)]
    pub note: Option<String>,
    #[serde(default)]
    pub run_on_latest_version: Option<bool>,
}

/// The union answer of `clearDagRuns`: a dry run returns the affected Task Instances, a real
/// clear the cleared runs. Both arms carry `total_entries`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct DagRunClearResponse {
    #[serde(default)]
    pub dag_runs: Vec<DagRunResponse>,
    #[serde(default)]
    pub task_instances: Vec<TaskInstanceResponse>,
    pub total_entries: i64,
}

/// One selected Task Instance of a clear request.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct TaskInstanceClearTarget {
    pub dag_id: String,
    pub dag_run_id: String,
    pub task_id: String,
    pub map_index: i32,
    #[serde(default)]
    pub region_id: Option<String>,
    #[serde(default)]
    pub region_index: Option<i32>,
}

/// The UI's clear-dialog options (`ClearTaskInstancesBody`) grouped per run by the server.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct TaskInstanceClearRequest {
    pub task_instances: Vec<TaskInstanceClearTarget>,
    pub dry_run: bool,
    #[serde(default)]
    pub only_failed: bool,
    #[serde(default)]
    pub include_upstream: bool,
    #[serde(default)]
    pub include_downstream: bool,
    #[serde(default)]
    pub include_future: bool,
    #[serde(default)]
    pub include_past: bool,
    #[serde(default)]
    pub prevent_running_task: bool,
    #[serde(default)]
    pub note: Option<String>,
}

/// `ClearTaskInstanceCollectionResponse`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct TaskInstanceClearResponse {
    pub task_instances: Vec<TaskInstanceResponse>,
    pub total_entries: i64,
}

/// The single-row note/state patch shared by the row actions and the bulk dialogs.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct DagRunPatchRequest {
    pub dag_id: String,
    pub dag_run_id: String,
    #[serde(default)]
    pub state: Option<String>,
    #[serde(default)]
    pub note: Option<String>,
}

/// The Task Instance equivalent; `map_index` picks a mapped row only when it is set.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct TaskInstancePatchRequest {
    pub dag_id: String,
    pub dag_run_id: String,
    pub task_id: String,
    #[serde(default)]
    pub map_index: Option<i32>,
    #[serde(default)]
    pub region_id: Option<String>,
    #[serde(default)]
    pub region_index: Option<i32>,
    #[serde(default)]
    pub state: Option<String>,
    #[serde(default)]
    pub note: Option<String>,
    #[serde(default)]
    pub include_upstream: bool,
    #[serde(default)]
    pub include_downstream: bool,
}

fn default_executor_config() -> String {
    "{}".to_string()
}

/// The domain layer serializes a missing pickled config as `null`; the reference renders `"{}"`.
fn deserialize_executor_config<'de, D>(deserializer: D) -> Result<String, D::Error>
where
    D: serde::Deserializer<'de>,
{
    Ok(Option::<String>::deserialize(deserializer)?.unwrap_or_else(default_executor_config))
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn dag_run() -> DagRunResponse {
        DagRunResponse {
            dag_run_id: "manual__2026-01-15T12:00:00+00:00".into(),
            dag_id: "ui_parity_healthy".into(),
            logical_date: None,
            queued_at: None,
            start_date: Some("2026-01-15T12:00:01Z".into()),
            end_date: None,
            duration: None,
            data_interval_start: None,
            data_interval_end: None,
            run_after: Some("2026-01-15T12:00:00Z".into()),
            last_scheduling_decision: None,
            run_type: "manual".into(),
            state: Some("running".into()),
            triggered_by: Some("rest_api".into()),
            triggering_user_name: Some("airflow".into()),
            conf: Some(json!({"country": "FR"})),
            note: None,
            dag_versions: Vec::new(),
            bundle_version: None,
            dag_display_name: "Healthy".into(),
            partition_key: None,
            partition_date: None,
            team_name: None,
        }
    }

    #[test]
    fn dag_run_round_trips() {
        let response = dag_run();
        let text = serde_json::to_string(&response).unwrap();
        let parsed: DagRunResponse = serde_json::from_str(&text).unwrap();
        assert_eq!(parsed, response);
        assert!(text.contains(r#""run_after":"2026-01-15T12:00:00Z""#));
    }

    #[test]
    fn task_instance_omits_the_optional_region_fields() {
        let response = TaskInstanceResponse {
            id: "00000000-0000-0000-0000-000000000001".into(),
            task_id: "work".into(),
            dag_id: "d".into(),
            dag_run_id: "r".into(),
            map_index: -1,
            region_id: None,
            region_index: None,
            in_loop: false,
            loop_iteration: None,
            logical_date: None,
            run_after: Some("2026-01-15T12:00:00Z".into()),
            start_date: None,
            end_date: None,
            duration: None,
            state: None,
            try_number: 0,
            max_tries: 0,
            task_display_name: "work".into(),
            dag_display_name: "D".into(),
            hostname: None,
            unixname: None,
            pool: "default_pool".into(),
            pool_slots: 1,
            queue: None,
            priority_weight: None,
            operator: None,
            operator_name: None,
            queued_when: None,
            scheduled_when: None,
            pid: None,
            executor: None,
            executor_config: "{}".into(),
            note: None,
            rendered_map_index: None,
            rendered_fields: None,
            trigger: None,
            triggerer_job: None,
            dag_version: None,
            team_name: None,
            state_reason: None,
            retry_at: None,
        };
        let text = serde_json::to_string(&response).unwrap();
        assert!(!text.contains("region_id"));
        assert!(text.contains(r#""executor_config":"{}""#));
        assert!(text.contains(r#""state":null"#));
    }

    #[test]
    fn a_null_executor_config_deserializes_to_the_empty_dict() {
        let mut value = serde_json::to_value(TaskInstanceResponse {
            id: "1".into(),
            task_id: "work".into(),
            dag_id: "d".into(),
            dag_run_id: "r".into(),
            map_index: -1,
            region_id: None,
            region_index: None,
            in_loop: false,
            loop_iteration: None,
            logical_date: None,
            run_after: None,
            start_date: None,
            end_date: None,
            duration: None,
            state: None,
            try_number: 0,
            max_tries: 0,
            task_display_name: "work".into(),
            dag_display_name: "D".into(),
            hostname: None,
            unixname: None,
            pool: "default_pool".into(),
            pool_slots: 1,
            queue: None,
            priority_weight: None,
            operator: None,
            operator_name: None,
            queued_when: None,
            scheduled_when: None,
            pid: None,
            executor: None,
            executor_config: "{}".into(),
            note: None,
            rendered_map_index: None,
            rendered_fields: None,
            trigger: None,
            triggerer_job: None,
            dag_version: None,
            team_name: None,
            state_reason: None,
            retry_at: None,
        })
        .unwrap();
        value["executor_config"] = serde_json::Value::Null;
        let parsed: TaskInstanceResponse = serde_json::from_value(value).unwrap();
        assert_eq!(parsed.executor_config, "{}");
    }

    #[test]
    fn bulk_response_carries_only_the_action_that_ran() {
        let response = BulkResponse::update(BulkActionResponse {
            success: vec!["d.r".into()],
            errors: vec![BulkEntityError {
                entity: Some("d.r2".into()),
                error: "nope".into(),
                status_code: None,
            }],
        });
        let text = serde_json::to_string(&response).unwrap();
        assert!(text.contains(r#""update":{"success":["d.r"],"errors""#));
        assert!(!text.contains("delete"));
        assert!(text.contains(r#"{"entity":"d.r2","error":"nope"}"#));
    }

    #[test]
    fn rest_bulk_and_clear_shapes_decode_without_changing_serialization() {
        let rest: BulkResponse = serde_json::from_str(
            r#"{"create":null,"update":{"success":["d.r"],"errors":[{"error":"nope","status_code":404}]},"delete":null}"#,
        )
        .unwrap();
        let update = rest.update.unwrap();
        assert_eq!(update.errors[0].error, "nope");
        assert_eq!(update.errors[0].status_code, Some(404));
        assert_eq!(update.errors[0].entity, None);

        let clear: DagRunClearResponse =
            serde_json::from_str(r#"{"task_instances":[],"total_entries":0}"#).unwrap();
        assert!(clear.dag_runs.is_empty());
        let clear: DagRunClearResponse = serde_json::from_str(
            r#"{"dag_runs":[],"total_entries":0,"total_entries_limit":null,"next_cursor":null,"previous_cursor":null}"#,
        )
        .unwrap();
        assert!(clear.task_instances.is_empty());
    }
}
