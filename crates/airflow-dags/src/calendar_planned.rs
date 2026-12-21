//! Planned-run expansion of the Dag calendar (`pages/Dag/Calendar`).
//!
//! Source: `core_api/services/ui/calendar.py:153-268` (`_get_planned_dag_runs`,
//! `_calculate_cron_planned_runs`, `_calculate_timetable_planned_runs`). The calendar shows the
//! runs the timetable would still create for the year of the last historical run.
//!
//! The reference steps the timetable from the last run's data interval and stops at the year
//! boundary, at the Dag's `end_date`, or after `MAX_PLANNED_RUNS`. Cron timetables step with
//! `CronMixin._get_next`, which is the data interval end of the next `next_dagrun_info`; both are
//! what [`airflow_timetable::Timetable::next_run_info`] returns with `catchup` = true.
//!
//! Stand-in: the non-cron branch of the reference asks `next_dagrun_info` with `catchup` = false;
//! here every timetable steps with `catchup` = true so a single loop covers them, which is what
//! matters for the core time-based schedules. Partitioned timetables contribute no planned runs
//! from a data interval (their runs carry `partition_date` rather than a data interval), and
//! custom/plugin timetables decode as `Unsupported`.

use chrono::{DateTime, Datelike, Timelike, Utc};
use serde_json::Value;

use airflow_timetable::{TimeRestriction, Timetable};

/// `CalendarService.MAX_PLANNED_RUNS`.
pub const MAX_PLANNED_RUNS: usize = 2000;

/// The truncation the calendar applies to a planned run.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum PlannedGranularity {
    Daily,
    Hourly,
}

impl PlannedGranularity {
    fn truncate(self, value: DateTime<Utc>) -> DateTime<Utc> {
        match self {
            Self::Hourly => value
                .with_minute(0)
                .and_then(|value| value.with_second(0))
                .and_then(|value| value.with_nanosecond(0))
                .unwrap_or(value),
            Self::Daily => value
                .with_hour(0)
                .and_then(|value| value.with_minute(0))
                .and_then(|value| value.with_second(0))
                .and_then(|value| value.with_nanosecond(0))
                .unwrap_or(value),
        }
    }
}

/// The planned runs of a serialized Dag, as `(truncated date, count)` in insertion order.
///
/// `last_interval` is the `data_interval_start`/`data_interval_end` of the last historical run;
/// without one (or without a periodic timetable) the reference plans nothing.
pub fn planned_runs(
    serialized_dag: &Value,
    last_interval: Option<(DateTime<Utc>, DateTime<Utc>)>,
    granularity: PlannedGranularity,
) -> Vec<(DateTime<Utc>, i64)> {
    let Some((_, last_end)) = last_interval else {
        return Vec::new();
    };
    let Some(timetable) = serialized_dag
        .get("timetable")
        .and_then(|value| Timetable::from_serialized(value).ok())
    else {
        return Vec::new();
    };
    if !timetable.periodic() {
        return Vec::new();
    }
    let restriction = TimeRestriction {
        earliest: timestamp_field(serialized_dag, "start_date"),
        latest: timestamp_field(serialized_dag, "end_date"),
        catchup: true,
    };
    let year = last_end.year();
    let mut last = Some(RunInterval {
        start: last_interval.unwrap().0,
        end: last_end,
    });
    let mut buckets: Vec<(DateTime<Utc>, i64)> = Vec::new();
    let mut total = 0usize;
    while total < MAX_PLANNED_RUNS {
        let Some(next) = last
            .and_then(|previous| {
                timetable
                    .next_run_info(Some(&previous.into()), Utc::now(), &restriction)
                    .ok()
                    .flatten()
            })
            .map(RunInterval::from)
        else {
            break;
        };
        total += 1;
        // `_calculate_cron_planned_runs`: a run after the last run's year ends the expansion.
        if next.end.year() != year {
            break;
        }
        let bucket = granularity.truncate(next.end);
        match buckets.iter_mut().find(|(date, _)| *date == bucket) {
            Some((_, count)) => *count += 1,
            None => buckets.push((bucket, 1)),
        }
        last = Some(next);
    }
    buckets
}

/// The last data interval of a run, the only part of `DagRunInfo` the reference reuses.
#[derive(Clone, Copy, Debug)]
struct RunInterval {
    start: DateTime<Utc>,
    end: DateTime<Utc>,
}

impl From<RunInterval> for airflow_timetable::RunInfo {
    fn from(interval: RunInterval) -> Self {
        Self {
            logical_date: Some(interval.start),
            data_interval_start: Some(interval.start),
            data_interval_end: Some(interval.end),
            run_after: interval.end,
            partition_key: None,
            partition_date: None,
        }
    }
}

impl From<airflow_timetable::RunInfo> for RunInterval {
    fn from(info: airflow_timetable::RunInfo) -> Self {
        Self {
            start: info
                .logical_date
                .or(info.data_interval_start)
                .unwrap_or(info.run_after),
            end: info.data_interval_end.unwrap_or(info.run_after),
        }
    }
}

/// A serialized date field: the serializer writes epoch seconds as a float.
fn timestamp_field(serialized_dag: &Value, field: &str) -> Option<DateTime<Utc>> {
    let seconds = serialized_dag.get(field)?.as_f64()?;
    let whole = seconds.trunc() as i64;
    let nanos = ((seconds - seconds.trunc()) * 1_000_000_000.0) as u32;
    DateTime::from_timestamp(whole, nanos)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn cron_dag(expression: &str) -> Value {
        serde_json::json!({
            "start_date": 1767225600.0,
            "end_date": null,
            "timetable": {
                "__type": "airflow.timetables.trigger.CronTriggerTimetable",
                "__var": {
                    "interval": 0.0,
                    "timezone": "UTC",
                    "expression": expression,
                    "run_immediately": false
                }
            }
        })
    }

    fn last_interval() -> (DateTime<Utc>, DateTime<Utc>) {
        (
            DateTime::from_timestamp(1768456800, 0).unwrap(),
            DateTime::from_timestamp(1768456800, 0).unwrap(),
        )
    }

    #[test]
    fn the_cron_schedule_expands_to_the_end_of_the_last_runs_year() {
        let planned = planned_runs(
            &cron_dag("0 6 * * *"),
            Some(last_interval()),
            PlannedGranularity::Daily,
        );
        assert_eq!(planned.len(), 350);
        assert_eq!(
            planned.first(),
            Some(&(DateTime::from_timestamp(1768521600, 0).unwrap(), 1))
        );
        assert_eq!(
            planned.last(),
            Some(&(DateTime::from_timestamp(1798675200, 0).unwrap(), 1))
        );
    }

    #[test]
    fn the_hourly_granularity_counts_each_tick() {
        let planned = planned_runs(
            &cron_dag("* * * * *"),
            Some((
                DateTime::from_timestamp(1768456860, 0).unwrap(),
                DateTime::from_timestamp(1768456860, 0).unwrap(),
            )),
            PlannedGranularity::Hourly,
        );
        assert_eq!(
            planned.first(),
            Some(&(DateTime::from_timestamp(1768456800, 0).unwrap(), 58))
        );
        assert!(planned.iter().all(|(_, count)| *count > 0));
        assert!(planned.len() <= MAX_PLANNED_RUNS);
    }

    #[test]
    fn a_timetable_that_does_not_schedule_plans_nothing() {
        let planned = planned_runs(
            &serde_json::json!({
                "start_date": 1767225600.0,
                "timetable": {
                    "__type": "airflow.timetables.simple.NullTimetable",
                    "__var": {}
                }
            }),
            Some(last_interval()),
            PlannedGranularity::Daily,
        );
        assert!(planned.is_empty());
        assert!(
            planned_runs(&cron_dag("0 6 * * *"), None, PlannedGranularity::Daily).is_empty(),
            "without a last run there is no year to expand"
        );
    }
}
