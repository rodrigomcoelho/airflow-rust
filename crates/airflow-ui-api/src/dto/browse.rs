//! Deadline and event-log responses for the `/deadlines` and `/events` pages.
//!
//! Sources: `airflow-core/src/airflow/api_fastapi/core_api/datamodels/ui/deadline.py`
//! (`DeadlineResponse`, `DeadlineCollectionResponse`) and `datamodels/event_logs.py`
//! (`EventLogResponse`, `EventLogCollectionResponse`) of Apache Airflow 3.4.1, including the
//! cursor fields. Field order and wire names match the serializers, so a payload from the REST
//! route and one from the UI BFF are interchangeable.

use serde::{Deserialize, Serialize};

/// `EventLogResponse` (`datamodels/event_logs.py:29-58`); `id`/`dttm` are the serializers'
/// `event_log_id`/`when` aliases.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct EventLogResponse {
    pub event_log_id: i32,
    pub when: String,
    pub task_instance_id: Option<String>,
    pub dag_id: Option<String>,
    pub task_id: Option<String>,
    pub run_id: Option<String>,
    pub map_index: Option<i32>,
    pub try_number: Option<i32>,
    pub event: String,
    pub logical_date: Option<String>,
    pub owner: Option<String>,
    pub owner_display_name: Option<String>,
    pub extra: Option<String>,
    pub dag_display_name: Option<String>,
    pub task_display_name: Option<String>,
    pub team_name: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct EventLogCollection {
    pub event_logs: Vec<EventLogResponse>,
    pub total_entries: i64,
    #[serde(default)]
    pub total_entries_limit: Option<i64>,
    #[serde(default)]
    pub next_cursor: Option<String>,
    #[serde(default)]
    pub previous_cursor: Option<String>,
}

/// `DeadlineResponse` (`datamodels/ui/deadline.py:31-46`).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct DeadlineResponse {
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

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct DeadlineCollection {
    pub deadlines: Vec<DeadlineResponse>,
    pub total_entries: i64,
}
