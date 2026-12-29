//! What a serialized Dag contributes to its timetable.

use chrono::{DateTime, Utc};
use serde_json::Value;

use crate::TimeRestriction;

/// `SerializedDAG._time_restriction` (`serialization/definitions/dag.py:442-456`), after
/// `SerializedBaseOperator.set_task_dag_references` fills missing task dates from the Dag.
pub fn dag_time_restriction(dag: &Value) -> Result<TimeRestriction, String> {
    let dag_start = timestamp_field(dag.get("start_date"), "dag.start_date")?;
    let dag_end = timestamp_field(dag.get("end_date"), "dag.end_date")?;
    let tasks = dag
        .get("tasks")
        .and_then(Value::as_array)
        .map(Vec::as_slice)
        .unwrap_or(&[]);
    let mut start_dates = Vec::new();
    let mut end_dates = Vec::new();
    for task in tasks {
        let task = task.get("__var").unwrap_or(task);
        let start = timestamp_field(task.get("start_date"), "task.start_date")?.or(dag_start);
        let end = timestamp_field(task.get("end_date"), "task.end_date")?.or(dag_end);
        if let Some(start) = start {
            start_dates.push(start);
        }
        if let Some(end) = end {
            end_dates.push(end);
        }
    }
    if let Some(start) = dag_start {
        start_dates.push(start);
    }
    let earliest = start_dates.into_iter().min();
    let mut latest = dag_end;
    if end_dates.len() == tasks.len() {
        if let Some(end) = dag_end {
            end_dates.push(end);
        }
        if let Some(end) = end_dates.into_iter().max() {
            latest = Some(end);
        }
    }
    Ok(TimeRestriction {
        earliest,
        latest,
        catchup: dag.get("catchup").and_then(Value::as_bool).unwrap_or(true),
    })
}

fn timestamp_field(value: Option<&Value>, field: &str) -> Result<Option<DateTime<Utc>>, String> {
    match value {
        None | Some(Value::Null) => Ok(None),
        Some(Value::Number(number)) => {
            let seconds = number
                .as_f64()
                .ok_or_else(|| format!("{field} is not a timestamp"))?;
            let micros = (seconds * 1_000_000.0).round() as i64;
            DateTime::<Utc>::from_timestamp_micros(micros)
                .map(Some)
                .ok_or_else(|| format!("{field} is out of range"))
        }
        Some(Value::String(text)) => Ok(Some(parse_datetime(text, field)?)),
        Some(_) => Err(format!("{field} has an unexpected type")),
    }
}

/// An ISO timestamp as Airflow writes it.
pub fn parse_datetime(text: &str, field: &str) -> Result<DateTime<Utc>, String> {
    if let Ok(value) = DateTime::parse_from_rfc3339(text) {
        return Ok(value.with_timezone(&Utc));
    }
    if let Ok(value) = DateTime::parse_from_str(text, "%Y-%m-%d %H:%M:%S%.f%:z") {
        return Ok(value.with_timezone(&Utc));
    }
    Err(format!("{field} is not an ISO timestamp: {text:?}"))
}
