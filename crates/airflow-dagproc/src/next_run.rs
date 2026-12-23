//! Built-in `next_dagrun*` computation, ported from `scripts/dagproc_child.py:94-125`.
//!
//! The reference `DagModel.calculate_dagrun_date_fields` maps the latest automated run through
//! `Timetable.run_info_from_dag_run` (`models/dag.py:543-550`, `:156-189`) and then asks
//! `Dag.next_dagrun_info` -> `Timetable.next_dagrun_info_v2`. Built-in timetables are computed
//! here in Rust; custom/plugin classpaths return [`NextRunError::Plugin`] so only those Dags are
//! routed to the Python timetable child.

use chrono::{DateTime, Utc};
use serde_json::Value;

use airflow_dagrow::NextRun;
use airflow_timetable::{RunInfo, TimeRestriction, Timetable, TimetableError};

#[derive(Debug)]
pub enum NextRunError {
    /// A custom/plugin timetable classpath: route this Dag to the Python timetable child.
    Plugin(String),
    /// Malformed built-in serialized data or reference run.
    Invalid(String),
}

impl std::fmt::Display for NextRunError {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            NextRunError::Plugin(type_name) => {
                write!(formatter, "custom timetable {type_name}")
            }
            NextRunError::Invalid(message) => formatter.write_str(message),
        }
    }
}

impl std::error::Error for NextRunError {}

/// Compute the six `next_dagrun*` columns for one serialized DAG document.
///
/// `reference_run` is the latest automated (`scheduled`/`backfill`) run, shaped like
/// `store::next_run_rows` builds it. `None` means the Dag has no previous automated run.
pub fn compute_next_run(
    data: &Value,
    reference_run: Option<&Value>,
    now: DateTime<Utc>,
) -> Result<Option<NextRun>, NextRunError> {
    let dag = data
        .get("dag")
        .filter(|dag| dag.is_object())
        .ok_or_else(|| NextRunError::Invalid("data has no dag object".into()))?;
    let serialized_timetable = dag
        .get("timetable")
        .ok_or_else(|| NextRunError::Invalid("dag has no timetable".into()))?;
    let timetable = match Timetable::from_serialized(serialized_timetable) {
        Ok(timetable) => timetable,
        Err(TimetableError::Unsupported(type_name)) => return Err(NextRunError::Plugin(type_name)),
        // `SerializedDAG.next_dagrun_info` catches timetable decode/schedule errors and returns
        // `None` when there is no reference run to map through `run_info_from_dag_run` first.
        Err(TimetableError::Invalid(message) | TimetableError::InvalidPartitionKey(message)) => {
            if reference_run.is_none() {
                return Ok(None);
            }
            return Err(NextRunError::Invalid(message));
        }
    };
    let restriction = time_restriction(dag)?;
    let last = match reference_run {
        Some(reference) => Some(reference_run_info(&timetable, reference)?),
        None => None,
    };
    match timetable.next_dagrun_info(last.as_ref(), now, &restriction) {
        Ok(Some(info)) => Ok(Some(next_run_from_info(info))),
        // `SerializedDAG.next_dagrun_info` catches timetable errors and logs them, returning None.
        Ok(None) | Err(_) => Ok(None),
    }
}

/// The Dag restriction for the plugin-timetable child, so the child does not need to deserialize
/// the full DAG document to rebuild `TimeRestriction`.
pub fn restriction_fields(data: &Value) -> Result<Value, NextRunError> {
    let dag = data
        .get("dag")
        .filter(|dag| dag.is_object())
        .ok_or_else(|| NextRunError::Invalid("data has no dag object".into()))?;
    let restriction = time_restriction(dag)?;
    let iso = |value: Option<DateTime<Utc>>| {
        value.map(|value| value.to_rfc3339_opts(chrono::SecondsFormat::AutoSi, false))
    };
    Ok(serde_json::json!({
        "earliest": iso(restriction.earliest),
        "latest": iso(restriction.latest),
        "catchup": restriction.catchup,
    }))
}

fn next_run_from_info(info: RunInfo) -> NextRun {
    NextRun {
        logical_date: info.logical_date,
        data_interval_start: info.data_interval_start,
        data_interval_end: info.data_interval_end,
        create_after: Some(info.run_after),
        partition_key: info.partition_key,
        partition_date: info.partition_date,
    }
}

/// `SerializedDAG._time_restriction` (`serialization/definitions/dag.py:442-456`), after
/// `SerializedBaseOperator.set_task_dag_references` fills missing task dates from the Dag.
fn time_restriction(dag: &Value) -> Result<TimeRestriction, NextRunError> {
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

/// `Timetable.run_info_from_dag_run` (`timetables/base.py:542-550`) plus
/// `get_run_data_interval` (`models/dag.py:156-189`).
fn reference_run_info(timetable: &Timetable, reference: &Value) -> Result<RunInfo, NextRunError> {
    let run_after = parse_required_datetime(reference, "run_after")?;
    let logical_date = parse_optional_datetime(reference, "logical_date")?;
    let partition_key = reference
        .get("partition_key")
        .and_then(Value::as_str)
        .map(str::to_owned);
    let partition_date = parse_optional_datetime(reference, "partition_date")?;
    let interval = if partition_key.is_some() {
        None
    } else {
        let start = parse_optional_datetime(reference, "data_interval_start")?;
        let end = parse_optional_datetime(reference, "data_interval_end")?;
        match (start, end) {
            (Some(start), Some(end)) => Some((start, end)),
            (None, None) => Some(timetable.infer_manual_data_interval(run_after)),
            (Some(_), None) | (None, Some(_)) => {
                return Err(NextRunError::Invalid(format!(
                    "inconsistent data interval on reference run (run_after={run_after})"
                )));
            }
        }
    };
    Ok(RunInfo {
        logical_date,
        data_interval_start: interval.map(|(start, _)| start),
        data_interval_end: interval.map(|(_, end)| end),
        run_after,
        partition_key,
        partition_date,
    })
}

fn timestamp_field(
    value: Option<&Value>,
    field: &str,
) -> Result<Option<DateTime<Utc>>, NextRunError> {
    match value {
        None | Some(Value::Null) => Ok(None),
        Some(Value::Number(number)) => {
            let seconds = number
                .as_f64()
                .ok_or_else(|| NextRunError::Invalid(format!("{field} is not a timestamp")))?;
            let micros = (seconds * 1_000_000.0).round() as i64;
            DateTime::<Utc>::from_timestamp_micros(micros)
                .map(Some)
                .ok_or_else(|| NextRunError::Invalid(format!("{field} is out of range")))
        }
        Some(Value::String(text)) => Ok(Some(parse_datetime(text, field)?)),
        Some(_) => Err(NextRunError::Invalid(format!(
            "{field} has an unexpected type"
        ))),
    }
}

fn parse_optional_datetime(
    object: &Value,
    field: &str,
) -> Result<Option<DateTime<Utc>>, NextRunError> {
    match object.get(field) {
        None | Some(Value::Null) => Ok(None),
        Some(Value::String(text)) => parse_datetime(text, field).map(Some),
        Some(_) => Err(NextRunError::Invalid(format!(
            "reference_run.{field} is not a string"
        ))),
    }
}

fn parse_required_datetime(object: &Value, field: &str) -> Result<DateTime<Utc>, NextRunError> {
    parse_optional_datetime(object, field)?
        .ok_or_else(|| NextRunError::Invalid(format!("reference_run.{field} is missing")))
}

fn parse_datetime(text: &str, field: &str) -> Result<DateTime<Utc>, NextRunError> {
    if let Ok(value) = DateTime::parse_from_rfc3339(text) {
        return Ok(value.with_timezone(&Utc));
    }
    if let Ok(value) = DateTime::parse_from_str(text, "%Y-%m-%d %H:%M:%S%.f%:z") {
        return Ok(value.with_timezone(&Utc));
    }
    Err(NextRunError::Invalid(format!(
        "{field} is not an ISO timestamp: {text:?}"
    )))
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn instant(text: &str) -> DateTime<Utc> {
        text.parse().expect("test instant")
    }

    fn corpus() -> Vec<Value> {
        serde_json::from_str(include_str!(
            "../../airflow-dagrow/tests/fixtures/serialized.json"
        ))
        .expect("serialized fixture")
    }

    fn find<'a>(docs: &'a [Value], dag_id: &str) -> &'a Value {
        docs.iter()
            .find(|entry| entry["dag_id"].as_str() == Some(dag_id))
            .map(|entry| &entry["data"])
            .unwrap_or_else(|| panic!("missing dag {dag_id}"))
    }

    #[test]
    fn corpus_builtins_are_native_and_only_the_plugin_is_routed() {
        let now = instant("2026-11-20T15:30:00Z");
        let mut native_some = 0;
        let mut native_none = 0;
        let mut plugin = 0;
        for entry in corpus() {
            let dag_id = entry["dag_id"].as_str().expect("dag id");
            match compute_next_run(&entry["data"], None, now) {
                Ok(Some(_)) => native_some += 1,
                Ok(None) => native_none += 1,
                Err(NextRunError::Plugin(type_name)) => {
                    assert_eq!(dag_id, "example_workday_timetable");
                    assert!(
                        type_name.starts_with(
                            "airflow.example_dags.plugins.workday.AfterWorkdayTimetable"
                        ),
                        "{type_name}"
                    );
                    plugin += 1;
                }
                Err(error) => panic!("{dag_id}: {error}"),
            }
        }
        assert_eq!(plugin, 1);
        assert_eq!(native_none, 84);
        assert_eq!(native_some, 37);
    }

    #[test]
    fn cron_reference_run_advances_and_fallback_inference_matches_reference() {
        let docs = corpus();
        let data = find(&docs, "example_bash_operator");
        let now = instant("2026-11-20T15:30:00Z");
        let first = compute_next_run(data, None, now)
            .expect("native")
            .expect("first run");
        assert_eq!(first.logical_date, Some(instant("2026-11-20T00:00:00Z")));
        assert_eq!(first.create_after, Some(instant("2026-11-20T00:00:00Z")));

        let reference = json!({
            "run_after": "2026-11-20T00:00:00+00:00",
            "data_interval_start": "2026-11-20T00:00:00+00:00",
            "data_interval_end": "2026-11-20T00:00:00+00:00",
            "logical_date": "2026-11-20T00:00:00+00:00",
            "partition_key": null,
            "partition_date": null,
        });
        let next = compute_next_run(data, Some(&reference), now)
            .expect("native")
            .expect("next run");
        assert_eq!(next.logical_date, Some(instant("2026-11-21T00:00:00Z")));

        // Missing data interval fields are inferred with infer_manual_data_interval.
        let mut inferred = reference.clone();
        inferred["data_interval_start"] = Value::Null;
        inferred["data_interval_end"] = Value::Null;
        let next_inferred = compute_next_run(data, Some(&inferred), now)
            .expect("native")
            .expect("inferred next run");
        assert_eq!(next_inferred.logical_date, next.logical_date);

        // A partitioned reference run yields `data_interval=None`: last is treated as absent.
        let mut partitioned = reference;
        partitioned["partition_key"] = json!("p");
        let next_partitioned = compute_next_run(data, Some(&partitioned), now)
            .expect("native")
            .expect("first run again");
        assert_eq!(
            next_partitioned.logical_date,
            Some(instant("2026-11-20T00:00:00Z"))
        );
    }

    #[test]
    fn partition_timetables_produce_partition_fields_and_skip_logical_date() {
        let docs = corpus();
        let now = instant("2026-11-20T15:30:00Z");
        let data = find(&docs, "ingest_team_a_player_stats");
        let next = compute_next_run(data, None, now)
            .expect("native")
            .expect("partition run");
        assert_eq!(next.logical_date, None);
        assert_eq!(next.data_interval_start, None);
        assert_eq!(next.data_interval_end, None);
        assert_eq!(next.create_after, Some(instant("2026-11-20T16:00:00Z")));
        assert_eq!(next.partition_key.as_deref(), Some("2026-11-20T16:00:00"));
        assert_eq!(next.partition_date, Some(instant("2026-11-20T16:00:00Z")));

        // A partitioned reference run advances from its run_after, not its data interval.
        let data = find(&docs, "team_b_player_stats");
        let reference = json!({
            "run_after": "2026-11-20T16:15:00+00:00",
            "data_interval_start": null,
            "data_interval_end": null,
            "logical_date": null,
            "partition_key": "2026-11-20T16:15:00",
            "partition_date": "2026-11-20T16:15:00+00:00",
        });
        let next = compute_next_run(data, Some(&reference), instant("2026-11-20T16:20:00Z"))
            .expect("native")
            .expect("next partition");
        assert_eq!(next.create_after, Some(instant("2026-11-20T17:15:00Z")));
        assert_eq!(next.partition_key.as_deref(), Some("2026-11-20T17:15:00"));
    }

    #[test]
    fn asset_wrappers_and_never_schedules_match_reference() {
        let docs = corpus();
        let now = instant("2026-11-20T15:30:00Z");
        let wrapped = find(&docs, "conditional_asset_and_time_based_timetable");
        let next = compute_next_run(wrapped, None, now)
            .expect("wrapper decodes")
            .expect("wrapped cron run");
        assert_eq!(next.logical_date, Some(instant("2026-11-18T01:00:00Z")));
        assert_eq!(next.create_after, Some(instant("2026-11-18T01:00:00Z")));

        for dag_id in [
            "aggregate_regional_sales",
            "asset_produces_2",
            "asset_alias_example_alias_consumer",
            "ingest_regional_sales",
        ] {
            assert!(
                compute_next_run(find(&docs, dag_id), None, now)
                    .expect("native")
                    .is_none(),
                "{dag_id}"
            );
        }
    }

    #[test]
    fn time_restriction_matches_dag_and_task_date_precedence() {
        let restriction = time_restriction(&json!({
            "start_date": 100.0,
            "end_date": null,
            "catchup": false,
            "tasks": [
                {"__var": {"start_date": 150.0, "end_date": 300.0}},
                {"__var": {"start_date": null, "end_date": null}}
            ]
        }))
        .expect("restriction");
        assert_eq!(restriction.earliest, Some(instant("1970-01-01T00:01:40Z")));
        assert_eq!(restriction.latest, None);
        assert!(!restriction.catchup);

        let restriction = time_restriction(&json!({
            "start_date": 100.0,
            "end_date": 250.0,
            "catchup": true,
            "tasks": [
                {"__var": {"start_date": 150.0, "end_date": 200.0}},
                {"__var": {"start_date": null, "end_date": 400.0}}
            ]
        }))
        .expect("restriction");
        assert_eq!(restriction.earliest, Some(instant("1970-01-01T00:01:40Z")));
        assert_eq!(restriction.latest, Some(instant("1970-01-01T00:06:40Z")));
        assert!(restriction.catchup);

        // Every task has an explicit end_date: max(task ends, dag end_date).
        let restriction = time_restriction(&json!({
            "start_date": null,
            "end_date": 250.0,
            "catchup": true,
            "tasks": [
                {"__var": {"end_date": 300.0}},
                {"__var": {"end_date": 200.0}}
            ]
        }))
        .expect("restriction");
        assert_eq!(restriction.earliest, None);
        assert_eq!(restriction.latest, Some(instant("1970-01-01T00:05:00Z")));
    }
}
