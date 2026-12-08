//! `/ui/calendar` DTOs (RT-08).
//!
//! Sources (Apache Airflow 3.4.0): `core_api/datamodels/ui/calendar.py` —
//! `CalendarTimeRangeResponse`/`CalendarTimeRangeCollectionResponse` and
//! `CalendarDeadlineResponse`/`CalendarDeadlineCollectionResponse`.

use serde::{Deserialize, Serialize};

/// One aggregated run bucket: a truncated date, a run state and how many runs hit it.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct CalendarRun {
    pub date: String,
    pub state: String,
    pub count: i64,
    #[serde(default)]
    pub is_backfill: bool,
}

/// `CalendarTimeRangeCollectionResponse`.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct CalendarRunCollection {
    pub total_entries: i64,
    pub dag_runs: Vec<CalendarRun>,
}

/// One aggregated deadline bucket: a truncated date, whether the deadlines were missed, and how
/// many.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct CalendarDeadline {
    pub date: String,
    pub missed: bool,
    pub count: i64,
}

/// `CalendarDeadlineCollectionResponse`.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct CalendarDeadlineCollection {
    pub total_entries: i64,
    pub deadlines: Vec<CalendarDeadline>,
}
