//! Dag responses: the public `/api/v2/dags` record and the enriched `/ui/dags` BFF row.
//!
//! Sources:
//! - `airflow-core/src/airflow/api_fastapi/core_api/datamodels/dags.py:66-160` (`DAGResponse`,
//!   aliases, `is_backfillable`, `file_token`).
//! - `airflow-core/src/airflow/api_fastapi/core_api/datamodels/ui/dags.py:25-35`
//!   (`DAGWithLatestDagRunsResponse` and collections).
//! - `airflow-core/src/airflow/api_fastapi/core_api/datamodels/ui/dag_runs.py:25-45`
//!   (`DAGRunLightResponse`, including the computed `duration`).
//! - `airflow-core/src/airflow/api_fastapi/core_api/routes/ui/dags.py:98` —
//!   `response_model_exclude_none=True`, so the BFF omits `null` fields at every nesting level.
//!   That is why the `Ui*` types use `skip_serializing_if = "Option::is_none"`.
//!
//! Field order matters: pydantic serializes inherited fields first and computed fields
//! (`is_backfillable`, `file_token`, `duration`) last, so the structs below keep that order.

use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};
use serde_json::Value;

/// `DagTagResponse`. `dag_display_name` is resolved from the parent Dag via `AliasPath`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct DagTag {
    pub name: String,
    pub dag_id: String,
    pub dag_display_name: String,
}

/// The public Dag record (`/api/v2/dags`); nullable fields are serialized as `null`, which is
/// what the recorded reference bodies do.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct DagResponse {
    pub dag_id: String,
    pub dag_display_name: String,
    pub is_paused: bool,
    #[serde(default = "default_scheduling_state")]
    pub scheduling_state: String,
    pub is_stale: bool,
    pub last_parsed_time: Option<String>,
    pub last_parse_duration: Option<f64>,
    pub last_expired: Option<String>,
    pub bundle_name: Option<String>,
    pub bundle_version: Option<String>,
    pub relative_fileloc: Option<String>,
    pub fileloc: Option<String>,
    pub description: Option<String>,
    pub timetable_summary: Option<String>,
    pub timetable_description: Option<String>,
    pub timetable_partitioned: bool,
    pub timetable_periodic: bool,
    pub tags: Vec<DagTag>,
    pub max_active_tasks: i64,
    pub max_active_runs: Option<i64>,
    pub max_consecutive_failed_dag_runs: i64,
    pub has_task_concurrency_limits: bool,
    pub has_import_errors: bool,
    pub next_dagrun_logical_date: Option<String>,
    pub next_dagrun_data_interval_start: Option<String>,
    pub next_dagrun_data_interval_end: Option<String>,
    pub next_dagrun_run_after: Option<String>,
    pub allowed_run_types: Option<Vec<String>>,
    pub owners: Vec<String>,
    pub is_backfillable: bool,
    pub file_token: String,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct DagCollection {
    pub dags: Vec<DagResponse>,
    pub total_entries: i64,
}

/// `DAGRunLightResponse` as serialized inside `/ui/dags`: nulls omitted, computed `duration`
/// last. `duration` is `(end_date - start_date).total_seconds()` when both exist.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct DagRunLight {
    pub id: i64,
    pub dag_id: String,
    pub run_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub logical_date: Option<String>,
    pub run_after: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub start_date: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub end_date: Option<String>,
    pub state: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub duration: Option<f64>,
}

/// One enriched `/ui/dags` row.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct UiDag {
    pub dag_id: String,
    pub dag_display_name: String,
    pub is_paused: bool,
    #[serde(default = "default_scheduling_state")]
    pub scheduling_state: String,
    pub is_stale: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_parsed_time: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_parse_duration: Option<f64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_expired: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub bundle_name: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub bundle_version: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub relative_fileloc: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub fileloc: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub description: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub timetable_summary: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub timetable_description: Option<String>,
    pub timetable_partitioned: bool,
    pub timetable_periodic: bool,
    pub tags: Vec<DagTag>,
    pub max_active_tasks: i64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_active_runs: Option<i64>,
    pub max_consecutive_failed_dag_runs: i64,
    pub has_task_concurrency_limits: bool,
    pub has_import_errors: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub next_dagrun_logical_date: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub next_dagrun_data_interval_start: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub next_dagrun_data_interval_end: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub next_dagrun_run_after: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub allowed_run_types: Option<Vec<String>>,
    pub owners: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub asset_expression: Option<Value>,
    pub latest_dag_runs: Vec<DagRunLight>,
    pub has_unfinished_runs: bool,
    /// `HITLDetail` rows. Typed once the HITL family is ported (FND/RT-31); the BFF currently
    /// rejects `has_pending_actions` instead of returning an untyped body.
    pub pending_actions: Vec<Value>,
    pub is_favorite: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub team_name: Option<String>,
    pub is_backfillable: bool,
    pub file_token: String,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct UiDagCollection {
    pub total_entries: i64,
    pub dags: Vec<UiDag>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct DagFolder {
    pub bundle_name: String,
    pub folder: String,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct DagFolderCollection {
    pub folders: Vec<DagFolder>,
    pub total_entries: i64,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct DagTimetableTypeCollection {
    pub timetable_types: Vec<String>,
    pub total_entries: i64,
}

/// `DAGRunStateCountsResponse`: the four DagRun states, zero-filled in enum declaration order.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct DagRunStateCounts {
    pub queued: i64,
    pub running: i64,
    pub success: i64,
    pub failed: i64,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct DagRunStateCountsResponse {
    pub dag_id: String,
    pub state_counts: DagRunStateCounts,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct DagRunStateCountsCollection {
    pub dags: Vec<DagRunStateCountsResponse>,
    pub state_count_limit: i64,
}

/// `DAGRecentTaskInstanceStateCountsResponse` (`datamodels/ui/dags.py:60-71`): counts cover every
/// running run of the Dag, or its latest run when none is running. `state_counts` only carries
/// states present in those runs; task instances without a state are keyed `no_status`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct DagRecentTaskStateCounts {
    pub dag_id: String,
    pub run_ids: Vec<String>,
    pub state_counts: BTreeMap<String, i64>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct DagRecentTaskStateCountsCollection {
    pub dags: Vec<DagRecentTaskStateCounts>,
}

fn default_scheduling_state() -> String {
    "active".to_string()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn tag(name: &str) -> DagTag {
        DagTag {
            name: name.into(),
            dag_id: "canary".into(),
            dag_display_name: "Canary".into(),
        }
    }

    fn ui_dag() -> UiDag {
        UiDag {
            dag_id: "canary".into(),
            dag_display_name: "Canary".into(),
            is_paused: false,
            scheduling_state: "active".into(),
            is_stale: false,
            last_parsed_time: Some("2026-01-01T00:00:00Z".into()),
            last_parse_duration: Some(0.5),
            last_expired: None,
            bundle_name: Some("dags-folder".into()),
            bundle_version: None,
            relative_fileloc: Some("canary.py".into()),
            fileloc: Some("/opt/airflow/dags/canary.py".into()),
            description: None,
            timetable_summary: Some("@daily".into()),
            timetable_description: None,
            timetable_partitioned: false,
            timetable_periodic: true,
            tags: vec![tag("a")],
            max_active_tasks: 16,
            max_active_runs: Some(16),
            max_consecutive_failed_dag_runs: 0,
            has_task_concurrency_limits: false,
            has_import_errors: false,
            next_dagrun_logical_date: None,
            next_dagrun_data_interval_start: None,
            next_dagrun_data_interval_end: None,
            next_dagrun_run_after: None,
            allowed_run_types: None,
            owners: vec!["airflow".into()],
            asset_expression: None,
            latest_dag_runs: vec![DagRunLight {
                id: 7,
                dag_id: "canary".into(),
                run_id: "scheduled__2026-01-01".into(),
                logical_date: Some("2026-01-01T00:00:00Z".into()),
                run_after: "2026-01-01T00:00:00Z".into(),
                start_date: Some("2026-01-01T00:00:01Z".into()),
                end_date: Some("2026-01-01T00:00:03.500000Z".into()),
                state: "success".into(),
                duration: Some(2.5),
            }],
            has_unfinished_runs: false,
            pending_actions: Vec::new(),
            is_favorite: true,
            team_name: None,
            is_backfillable: true,
            file_token: "token".into(),
        }
    }

    #[test]
    fn ui_dag_golden_shape_and_field_order() {
        let collection = UiDagCollection {
            total_entries: 1,
            dags: vec![ui_dag()],
        };
        assert_eq!(
            serde_json::to_string(&collection).unwrap(),
            r#"{"total_entries":1,"dags":[{"dag_id":"canary","dag_display_name":"Canary","is_paused":false,"scheduling_state":"active","is_stale":false,"last_parsed_time":"2026-01-01T00:00:00Z","last_parse_duration":0.5,"bundle_name":"dags-folder","relative_fileloc":"canary.py","fileloc":"/opt/airflow/dags/canary.py","timetable_summary":"@daily","timetable_partitioned":false,"timetable_periodic":true,"tags":[{"name":"a","dag_id":"canary","dag_display_name":"Canary"}],"max_active_tasks":16,"max_active_runs":16,"max_consecutive_failed_dag_runs":0,"has_task_concurrency_limits":false,"has_import_errors":false,"owners":["airflow"],"latest_dag_runs":[{"id":7,"dag_id":"canary","run_id":"scheduled__2026-01-01","logical_date":"2026-01-01T00:00:00Z","run_after":"2026-01-01T00:00:00Z","start_date":"2026-01-01T00:00:01Z","end_date":"2026-01-01T00:00:03.500000Z","state":"success","duration":2.5}],"has_unfinished_runs":false,"pending_actions":[],"is_favorite":true,"is_backfillable":true,"file_token":"token"}]}"#
        );
    }

    #[test]
    fn nulls_are_omitted_from_the_ui_row() {
        let body = serde_json::to_string(&ui_dag()).unwrap();
        for absent in [
            "last_expired",
            "bundle_version",
            "description",
            "timetable_description",
            "next_dagrun_logical_date",
            "allowed_run_types",
            "asset_expression",
            "team_name",
        ] {
            assert!(!body.contains(absent), "{absent} must be excluded");
        }
        assert!(body.contains(r#""pending_actions":[]"#));
    }

    #[test]
    fn public_dag_keeps_nulls() {
        let collection = DagCollection {
            dags: vec![DagResponse {
                dag_id: "canary".into(),
                dag_display_name: "Canary".into(),
                is_paused: false,
                scheduling_state: "active".into(),
                is_stale: false,
                last_parsed_time: None,
                last_parse_duration: None,
                last_expired: None,
                bundle_name: None,
                bundle_version: None,
                relative_fileloc: None,
                fileloc: None,
                description: None,
                timetable_summary: None,
                timetable_description: None,
                timetable_partitioned: false,
                timetable_periodic: false,
                tags: vec![],
                max_active_tasks: 16,
                max_active_runs: None,
                max_consecutive_failed_dag_runs: 0,
                has_task_concurrency_limits: false,
                has_import_errors: false,
                next_dagrun_logical_date: None,
                next_dagrun_data_interval_start: None,
                next_dagrun_data_interval_end: None,
                next_dagrun_run_after: None,
                allowed_run_types: None,
                owners: vec![],
                is_backfillable: false,
                file_token: "t".into(),
            }],
            total_entries: 1,
        };
        let body = serde_json::to_string(&collection).unwrap();
        assert!(body.contains(r#""last_parsed_time":null"#));
        assert!(body.contains(r#""allowed_run_types":null"#));
    }

    #[test]
    fn ui_dag_deserializes_without_optional_keys() {
        let body = serde_json::to_string(&ui_dag()).unwrap();
        let parsed: UiDag = serde_json::from_str(&body).unwrap();
        assert_eq!(parsed, ui_dag());
    }

    #[test]
    fn recent_task_counts_keep_the_state_map() {
        let collection = DagRecentTaskStateCountsCollection {
            dags: vec![DagRecentTaskStateCounts {
                dag_id: "canary".into(),
                run_ids: vec!["manual__1".into(), "scheduled__2".into()],
                state_counts: BTreeMap::from([
                    ("success".to_string(), 3),
                    ("no_status".to_string(), 1),
                ]),
            }],
        };
        assert_eq!(
            serde_json::to_string(&collection).unwrap(),
            r#"{"dags":[{"dag_id":"canary","run_ids":["manual__1","scheduled__2"],"state_counts":{"no_status":1,"success":3}}]}"#
        );
    }

    #[test]
    fn state_counts_keep_enum_order() {
        let value = DagRunStateCounts {
            queued: 0,
            running: 1,
            success: 2,
            failed: 3,
        };
        assert_eq!(
            serde_json::to_string(&value).unwrap(),
            r#"{"queued":0,"running":1,"success":2,"failed":3}"#
        );
    }
}
