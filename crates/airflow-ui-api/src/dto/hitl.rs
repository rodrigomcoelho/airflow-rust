//! Human-in-the-loop responses for the `/required_actions` page.
//!
//! Sources: `airflow-core/src/airflow/api_fastapi/core_api/datamodels/hitl.py`
//! (`HITLDetail`, `HITLDetailCollection`, `HITLUser`, `HITLDetailResponse`) of Apache Airflow
//! 3.4.0. Field names match the serializers, so the same payload works from the native BFF and
//! from `GET /api/v2/dags/~/dagRuns/~/hitlDetails`.

use serde::{Deserialize, Serialize};
use serde_json::Value;

use super::runs::TaskInstanceResponse;

/// `HITLUser` (`datamodels/hitl.py:86-91`).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct HitlUser {
    pub id: String,
    pub name: String,
}

/// `HITLDetail` (`datamodels/hitl.py:126-129`) with its `TaskInstanceResponse`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct HitlDetail {
    pub options: Vec<String>,
    pub subject: String,
    #[serde(default)]
    pub body: Option<String>,
    #[serde(default)]
    pub defaults: Option<Vec<String>>,
    #[serde(default)]
    pub multiple: bool,
    #[serde(default)]
    pub params: Value,
    #[serde(default)]
    pub assigned_users: Vec<HitlUser>,
    #[serde(default)]
    pub created_at: Option<String>,
    #[serde(default)]
    pub responded_by_user: Option<HitlUser>,
    #[serde(default)]
    pub responded_at: Option<String>,
    #[serde(default)]
    pub chosen_options: Option<Vec<String>>,
    #[serde(default)]
    pub params_input: Value,
    #[serde(default)]
    pub response_received: bool,
    pub task_instance: TaskInstanceResponse,
}

/// `HITLDetailCollection` (`datamodels/hitl.py:132-136`).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct HitlDetailCollection {
    pub hitl_details: Vec<HitlDetail>,
    pub total_entries: i64,
}

/// `HITLDetailResponse` (`datamodels/hitl.py:78-84`).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct HitlResponse {
    pub responded_by: HitlUser,
    pub responded_at: String,
    pub chosen_options: Vec<String>,
    #[serde(default)]
    pub params_input: Value,
}

/// `UpdateHITLDetailPayload` (`datamodels/hitl.py:32-66`) plus the task-instance coordinates the
/// React write carries in the URL and the `map_index` path segment.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct HitlResponseRequest {
    pub dag_id: String,
    pub dag_run_id: String,
    pub task_id: String,
    #[serde(default = "default_map_index")]
    pub map_index: i32,
    #[serde(default)]
    pub region_id: Option<String>,
    #[serde(default)]
    pub region_index: Option<i32>,
    pub chosen_options: Vec<String>,
    #[serde(default)]
    pub params_input: Value,
    #[serde(default)]
    pub request_created_at: Option<String>,
}

fn default_map_index() -> i32 {
    -1
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;

    #[test]
    fn the_omitted_coordinates_default_to_the_unmapped_index() {
        let request: HitlResponseRequest = serde_json::from_value(json!({
            "dag_id": "dag",
            "dag_run_id": "run",
            "task_id": "task",
            "chosen_options": ["Approve"],
        }))
        .unwrap();
        assert_eq!(request.map_index, -1);
        assert_eq!(request.region_id, None);
        assert!(request.params_input.is_null());
        assert_eq!(request.request_created_at, None);
    }

    #[test]
    fn the_collection_keeps_the_wire_names() {
        let wire = r#"{
            "hitl_details": [{
                "options": ["Approve", "Reject"],
                "subject": "Approve?",
                "body": null,
                "defaults": null,
                "multiple": false,
                "params": {},
                "assigned_users": [{"id": "1", "name": "airflow"}],
                "created_at": "2026-01-15T11:56:20Z",
                "responded_by_user": null,
                "responded_at": null,
                "chosen_options": null,
                "params_input": {},
                "response_received": false,
                "task_instance": {
                    "id": "ti", "task_id": "t", "dag_id": "d", "dag_run_id": "r",
                    "map_index": -1, "in_loop": false, "logical_date": null,
                    "run_after": "2026-01-15T11:00:00Z", "start_date": null, "end_date": null,
                    "duration": null, "state": "awaiting_input", "try_number": 1,
                    "max_tries": 0, "task_display_name": "t", "dag_display_name": "d",
                    "hostname": null, "unixname": null, "pool": "default_pool",
                    "pool_slots": 1, "queue": null, "priority_weight": null,
                    "operator": "EmptyOperator", "operator_name": null, "queued_when": null,
                    "scheduled_when": null, "pid": null, "executor": "CeleryExecutor",
                    "note": null, "rendered_map_index": null, "team_name": null
                }
            }],
            "total_entries": 1
        }"#;
        let collection: HitlDetailCollection = serde_json::from_str(wire).unwrap();
        assert_eq!(collection.total_entries, 1);
        let detail = &collection.hitl_details[0];
        assert_eq!(detail.options, ["Approve", "Reject"]);
        assert_eq!(
            detail.task_instance.state.as_deref(),
            Some("awaiting_input")
        );
    }
}
