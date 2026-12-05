//! Grid responses: the run × task grid of the Dag, run and task-instance detail pages.
//!
//! Sources:
//! - `airflow-core/src/airflow/api_fastapi/core_api/datamodels/ui/common.py:59-112`
//!   (`GridNodeResponse`, `GridRunsResponse`; `duration` is a computed field).
//! - `airflow-core/src/airflow/api_fastapi/core_api/datamodels/ui/grid.py:24-39`
//!   (`LightGridTaskInstanceSummary`, `GridTISummaries`).
//! - `airflow-core/src/airflow/api_fastapi/core_api/datamodels/dag_versions.py:26-37`
//!   (`DagVersionResponse`).
//! - `airflow-core/src/airflow/api_fastapi/core_api/routes/ui/grid.py:100-420`
//!   (`/ui/grid/structure`, `/ui/grid/runs`, `/ui/grid/ti_summaries`).
//!
//! Field order matches pydantic: inherited/base fields first, computed `duration` last for a run
//! and `child_states` before the aggregate fields for a task instance. The `/ui/grid/runs` and
//! `/ui/grid/structure` routes use `response_model_exclude_none=True`, so the run and node structs
//! omit `None`; the NDJSON stream calls `model_dump_json()` without that flag and keeps nulls.

use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};

/// `DagVersionResponse` as nested in a grid run (`DagRun.dag_versions`).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct GridRunVersion {
    pub id: String,
    pub version_number: i32,
    pub dag_id: String,
    pub bundle_name: Option<String>,
    pub bundle_version: Option<String>,
    pub created_at: String,
    pub dag_display_name: String,
    pub bundle_url: Option<String>,
}

/// One run column. `duration` is `(end_date ?? now) - start_date` in seconds, and 0 without a
/// start date (`GridRunsResponse.duration`, `datamodels/ui/common.py:106-112`).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct GridRun {
    pub dag_id: String,
    pub run_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub queued_at: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub start_date: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub end_date: Option<String>,
    pub run_after: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub state: Option<String>,
    pub run_type: String,
    #[serde(default)]
    pub dag_versions: Vec<GridRunVersion>,
    pub has_missed_deadline: bool,
    pub has_note: bool,
    pub duration: f64,
}

/// One row in the grid's task tree. A node with `children` is a task group (`is_mapped` is set
/// only when the group itself or an ancestor is mapped, matching `task_group_to_dict_grid`).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct GridNode {
    pub id: String,
    pub label: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub children: Option<Vec<GridNode>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub is_mapped: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub is_loop: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub loop_max_iterations: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub loop_exit_task_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub loop_exit_criteria_doc: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub setup_teardown_type: Option<SetupTeardownType>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub doc_md: Option<String>,
}

/// `Literal["setup", "teardown"]` of `GridNodeResponse.setup_teardown_type`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SetupTeardownType {
    Setup,
    Teardown,
}

/// Per-task summary emitted by `/ui/grid/ti_summaries` (`LightGridTaskInstanceSummary`).
///
/// Nulls are kept: the stream serializes the pydantic model without `exclude_none`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct GridTaskInstanceSummary {
    pub task_id: String,
    pub task_display_name: String,
    pub state: Option<String>,
    pub child_states: Option<BTreeMap<String, i64>>,
    pub min_start_date: Option<String>,
    pub max_end_date: Option<String>,
    #[serde(default)]
    pub dag_version_number: Option<i32>,
    #[serde(default)]
    pub has_note: bool,
    #[serde(default)]
    pub loop_iterations_count: Option<i64>,
    #[serde(default)]
    pub latest_region_id: Option<String>,
    #[serde(default)]
    pub latest_region_index: Option<i32>,
    #[serde(default)]
    pub retry_at: Option<String>,
}

/// One NDJSON line: every task summary for a Dag run (`GridTISummaries`).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct GridTISummaries {
    pub run_id: String,
    pub dag_id: String,
    pub task_instances: Vec<GridTaskInstanceSummary>,
}

impl GridTISummaries {
    /// One NDJSON record, newline included. `serde_json` keeps the pydantic field order.
    pub fn to_ndjson_line(&self) -> String {
        let mut line = serde_json::to_string(self).expect("GridTISummaries always serialises");
        line.push('\n');
        line
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn ndjson_line_keeps_nulls_and_ends_with_a_newline() {
        let summary = GridTISummaries {
            run_id: "manual__1".into(),
            dag_id: "canary".into(),
            task_instances: vec![GridTaskInstanceSummary {
                task_id: "extract".into(),
                task_display_name: "extract".into(),
                state: None,
                child_states: None,
                min_start_date: None,
                max_end_date: None,
                dag_version_number: None,
                has_note: false,
                loop_iterations_count: None,
                latest_region_id: None,
                latest_region_index: None,
                retry_at: None,
            }],
        };
        let line = summary.to_ndjson_line();
        assert!(line.ends_with('\n'));
        assert!(line.contains(r#""state":null"#));
        assert!(line.contains(r#""child_states":null"#));
        assert!(!line[..line.len() - 1].contains('\n'));
    }

    #[test]
    fn grid_node_omits_null_optional_fields() {
        let node = GridNode {
            id: "extract".into(),
            label: "extract".into(),
            children: None,
            is_mapped: None,
            is_loop: None,
            loop_max_iterations: None,
            loop_exit_task_id: None,
            loop_exit_criteria_doc: None,
            setup_teardown_type: None,
            doc_md: None,
        };
        assert_eq!(
            serde_json::to_string(&node).unwrap(),
            r#"{"id":"extract","label":"extract"}"#
        );
    }
}
