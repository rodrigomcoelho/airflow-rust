//! Golden check against `harness/timetable/reference.json`, produced by
//! `harness/timetable/generate.py` from the pinned Airflow 3.4.1 reference.
//!
//! Every instant is compared to the microsecond: the fixture stores integer microseconds since
//! the epoch, so no float parsing or tolerance is involved.

use std::collections::BTreeSet;

use airflow_timetable::{RunInfo, TimeRestriction, Timetable, TimetableError, from_serialized};
use chrono::{DateTime, Utc};
use serde_json::Value;

fn fixture() -> Value {
    serde_json::from_str(include_str!("fixtures/reference.json")).expect("golden fixture parses")
}

fn instant(micros: i64) -> DateTime<Utc> {
    DateTime::from_timestamp_micros(micros).expect("fixture timestamp is in range")
}

fn micros(value: DateTime<Utc>) -> i64 {
    value.timestamp_micros()
}

fn interval(start: DateTime<Utc>, end: DateTime<Utc>) -> RunInfo {
    RunInfo {
        logical_date: Some(start),
        data_interval_start: Some(start),
        data_interval_end: Some(end),
        run_after: end,
        partition_key: None,
        partition_date: None,
    }
}

fn as_i64(value: &Value, field: &str) -> i64 {
    value
        .get(field)
        .and_then(Value::as_i64)
        .unwrap_or_else(|| panic!("fixture field {field} is an integer in {value}"))
}

#[test]
fn corpus_and_synthetic_cases_match_the_reference() {
    let fixture = fixture();
    let cases = fixture["cases"].as_array().expect("cases array");
    let mut supported = 0usize;
    let mut unsupported = 0usize;
    let mut unsupported_types = BTreeSet::new();

    for case in cases {
        let dag_id = case["dag_id"].as_str().expect("dag_id");
        let serialized = &case["serialized"]["timetable"];
        let expected_supported = case["supported"].as_bool().expect("supported flag");

        if !expected_supported {
            unsupported += 1;
            unsupported_types.insert(case["type"].as_str().expect("type").to_owned());
            let error = match from_serialized(serialized) {
                Err(error) => error,
                Ok(_) => panic!("{dag_id}: expected Unsupported, got a decoded timetable"),
            };
            assert!(
                matches!(error, TimetableError::Unsupported(_)),
                "{dag_id}: expected Unsupported, got {error:?}"
            );
            continue;
        }

        supported += 1;
        let timetable = from_serialized(serialized)
            .unwrap_or_else(|error| panic!("{dag_id}: decode failed: {error}"));

        for chain in case["chains"].as_array().expect("chains array") {
            let now = instant(as_i64(chain, "now_us"));
            let catchup = chain["catchup"].as_bool().expect("catchup");
            let restriction = TimeRestriction {
                earliest: chain
                    .get("earliest_us")
                    .filter(|value| !value.is_null())
                    .map(|value| instant(value.as_i64().expect("earliest_us"))),
                latest: chain
                    .get("latest_us")
                    .filter(|value| !value.is_null())
                    .map(|value| instant(value.as_i64().expect("latest_us"))),
                catchup,
            };
            let expected_runs = chain["runs"].as_array().expect("runs array");
            let label = format!(
                "{dag_id} now={} catchup={catchup} earliest={:?}",
                micros(now),
                restriction.earliest.map(micros)
            );

            let mut last: Option<RunInfo> = None;
            for expected in expected_runs {
                let run = timetable
                    .next_run_info(last.as_ref(), now, &restriction)
                    .unwrap_or_else(|error| panic!("{label}: scheduling failed: {error}"))
                    .unwrap_or_else(|| panic!("{label}: expected a run, got None"));
                assert_eq!(
                    micros(run.logical_date.expect("timed run has a logical date")),
                    as_i64(expected, "logical_date_us"),
                    "{label}"
                );
                assert_eq!(
                    micros(
                        run.data_interval_start
                            .expect("timed run has a data interval start")
                    ),
                    as_i64(expected, "start_us"),
                    "{label}"
                );
                assert_eq!(
                    micros(
                        run.data_interval_end
                            .expect("timed run has a data interval end")
                    ),
                    as_i64(expected, "end_us"),
                    "{label}"
                );
                assert_eq!(
                    micros(run.run_after),
                    as_i64(expected, "run_after_us"),
                    "{label}"
                );
                last = Some(run);
            }
            if expected_runs.len() < 3 {
                assert!(
                    timetable
                        .next_run_info(last.as_ref(), now, &restriction)
                        .unwrap_or_else(|error| panic!("{label}: scheduling failed: {error}"))
                        .is_none(),
                    "{label}: reference stopped after {} run(s), port kept scheduling",
                    expected_runs.len()
                );
            }
        }

        for manual in case["manual"].as_array().expect("manual array") {
            let run_after = instant(as_i64(manual, "run_after_us"));
            let (start, end) = timetable.infer_manual_data_interval(run_after);
            assert_eq!(
                micros(start),
                as_i64(manual, "start_us"),
                "{dag_id} manual start"
            );
            assert_eq!(micros(end), as_i64(manual, "end_us"), "{dag_id} manual end");
        }

        if let Some(chains) = case.get("v2_chains").and_then(Value::as_array) {
            for chain in chains {
                let now = instant(as_i64(chain, "now_us"));
                let catchup = chain["catchup"].as_bool().expect("catchup");
                let restriction = TimeRestriction {
                    earliest: chain
                        .get("earliest_us")
                        .filter(|value| !value.is_null())
                        .map(|value| instant(value.as_i64().expect("earliest_us"))),
                    latest: chain
                        .get("latest_us")
                        .filter(|value| !value.is_null())
                        .map(|value| instant(value.as_i64().expect("latest_us"))),
                    catchup,
                };
                let expected_runs = chain["runs"].as_array().expect("v2 runs array");
                let label = format!(
                    "{dag_id} v2 now={} catchup={catchup} earliest={:?}",
                    micros(now),
                    restriction.earliest.map(micros)
                );
                let mut last: Option<RunInfo> = None;
                for expected in expected_runs {
                    let run = timetable
                        .next_dagrun_info(last.as_ref(), now, &restriction)
                        .unwrap_or_else(|error| panic!("{label}: scheduling failed: {error}"))
                        .unwrap_or_else(|| panic!("{label}: expected a run, got None"));
                    let expected_time =
                        |field: &str| {
                            expected
                                .get(field)
                                .filter(|value| !value.is_null())
                                .map(|value| {
                                    instant(value.as_i64().unwrap_or_else(|| {
                                        panic!("{label}: {field} is an integer")
                                    }))
                                })
                        };
                    assert_eq!(
                        run.logical_date,
                        expected_time("logical_date_us"),
                        "{label}"
                    );
                    assert_eq!(
                        run.data_interval_start,
                        expected_time("start_us"),
                        "{label}"
                    );
                    assert_eq!(run.data_interval_end, expected_time("end_us"), "{label}");
                    assert_eq!(
                        Some(run.run_after),
                        expected_time("run_after_us"),
                        "{label}"
                    );
                    assert_eq!(
                        run.partition_key.as_deref(),
                        expected["partition_key"].as_str(),
                        "{label}"
                    );
                    assert_eq!(
                        run.partition_date,
                        expected_time("partition_date_us"),
                        "{label}"
                    );
                    last = Some(run);
                }
                if expected_runs.len() < 3 {
                    assert!(
                        timetable
                            .next_dagrun_info(last.as_ref(), now, &restriction)
                            .unwrap_or_else(|error| panic!("{label}: scheduling failed: {error}"))
                            .is_none(),
                        "{label}: reference stopped after {} run(s), port kept scheduling",
                        expected_runs.len()
                    );
                }
            }
        }
    }

    assert_eq!(supported + unsupported, cases.len());
    assert_eq!(supported, 166, "supported corpus + synthetic cases");
    assert_eq!(unsupported, 1, "custom/plugin case");
    assert_eq!(
        unsupported_types,
        BTreeSet::from(["airflow.example_dags.plugins.workday.AfterWorkdayTimetable".to_owned()])
    );
}

#[test]
fn cron_presets_expand_like_airflow() {
    for (preset, expected) in [
        ("@hourly", "0 * * * *"),
        ("@daily", "0 0 * * *"),
        ("@weekly", "0 0 * * 0"),
        ("@monthly", "0 0 1 * *"),
        ("@quarterly", "0 0 1 */3 *"),
        ("@yearly", "0 0 1 1 *"),
    ] {
        let serialized = serde_json::json!({
            "__type": "airflow.timetables.trigger.CronTriggerTimetable",
            "__var": {"expression": preset, "timezone": "UTC", "interval": 0.0,
                       "run_immediately": false}
        });
        let timetable = from_serialized(&serialized).expect("preset decodes");
        match &timetable {
            Timetable::CronTrigger { timetable } => {
                assert_eq!(timetable.schedule().expression(), expected, "{preset}");
            }
            other => panic!("{preset}: decoded to {other:?}"),
        }
    }

    // @daily from a mid-day instant runs at the next midnight, @hourly at the next hour.
    let restriction = TimeRestriction {
        earliest: None,
        latest: None,
        catchup: true,
    };
    let now = instant(1_767_225_600_000_000); // 2026-01-01T00:00:00Z
    let daily = from_serialized(&serde_json::json!({
        "__type": "airflow.timetables.trigger.CronTriggerTimetable",
        "__var": {"expression": "@daily", "timezone": "UTC", "interval": 0.0,
                   "run_immediately": false}
    }))
    .expect("daily");
    let run = daily
        .next_run_info(None, now + chrono::Duration::hours(12), &restriction)
        .expect("schedule")
        .expect("run at next midnight");
    assert_eq!(micros(run.run_after), 1_767_312_000_000_000);

    let hourly = from_serialized(&serde_json::json!({
        "__type": "airflow.timetables.trigger.CronTriggerTimetable",
        "__var": {"expression": "@hourly", "timezone": "UTC", "interval": 0.0,
                   "run_immediately": false}
    }))
    .expect("hourly");
    let run = hourly
        .next_run_info(None, now + chrono::Duration::minutes(20), &restriction)
        .expect("schedule")
        .expect("run at next hour");
    assert_eq!(micros(run.run_after), 1_767_229_200_000_000);
}

#[test]
fn dst_fold_visits_both_instants() {
    // From the reference: Europe/Zurich, 2026-10-25, hourly at :30. 02:30 local happens twice
    // (00:30Z and 01:30Z); the fold workaround must schedule both, then 03:30 local (02:30Z).
    let serialized = serde_json::json!({
        "__type": "airflow.timetables.trigger.CronTriggerTimetable",
        "__var": {"expression": "30 * * * *", "timezone": "Europe/Zurich", "interval": 0.0,
                   "run_immediately": false}
    });
    let timetable = from_serialized(&serialized).expect("fold case decodes");
    let now = instant(1_792_800_000_000_000); // 2026-10-24T00:00:00Z
    let restriction = TimeRestriction {
        earliest: Some(instant(1_792_886_400_000_000)), // 2026-10-25T00:00:00Z
        latest: None,
        catchup: true,
    };
    let mut last: Option<RunInfo> = None;
    let mut runs = Vec::new();
    for _ in 0..3 {
        let run = timetable
            .next_run_info(last.as_ref(), now, &restriction)
            .expect("schedule")
            .expect("run");
        runs.push(micros(run.run_after));
        last = Some(run);
    }
    assert_eq!(
        runs,
        vec![
            1_792_888_200_000_000, // 2026-10-25T00:30:00Z, first 02:30 (+02:00)
            1_792_891_800_000_000, // 2026-10-25T01:30:00Z, second 02:30 (+01:00)
            1_792_895_400_000_000, // 2026-10-25T02:30:00Z, 03:30 (+01:00)
        ]
    );
}

#[test]
fn unsupported_and_malformed_values_are_errors_not_panics() {
    for value in [
        serde_json::json!({"__type": "my.plugin.CustomTimetable", "__var": {}}),
        serde_json::json!({"__type": "airflow.example_dags.plugins.workday.AfterWorkdayTimetable",
                           "__var": {}}),
        serde_json::json!({"__type": "airflow.timetables.unported.FutureTimetable", "__var": {}}),
    ] {
        assert!(matches!(
            from_serialized(&value),
            Err(TimetableError::Unsupported(_))
        ));
    }
    assert!(matches!(
        from_serialized(&serde_json::json!({"__var": {}})),
        Err(TimetableError::Invalid(_))
    ));
    assert!(matches!(
        from_serialized(&serde_json::json!({
            "__type": "airflow.timetables.trigger.CronPartitionTimetable",
            "__var": {}
        })),
        Err(TimetableError::Invalid(_))
    ));
    assert!(matches!(
        from_serialized(&serde_json::json!({
            "__type": "airflow.timetables.trigger.CronTriggerTimetable",
            "__var": {"expression": "0 0 0 * * *", "timezone": "UTC", "interval": 0.0}
        })),
        Err(TimetableError::Invalid(_))
    ));
    assert!(matches!(
        from_serialized(&serde_json::json!({
            "__type": "airflow.timetables.interval.DeltaDataIntervalTimetable",
            "__var": {"delta": {"years": 1}}
        })),
        Err(TimetableError::Unsupported(_))
    ));
    assert!(matches!(
        from_serialized(&serde_json::json!({
            "__type": "airflow.timetables.trigger.CronTriggerTimetable",
            "__var": {"expression": "0 0 * * *", "timezone": "Mars/Olympus",
                      "interval": 0.0}
        })),
        Err(TimetableError::Invalid(_))
    ));
    // A wrapper around a custom timetable is still custom (routed to the Python child).
    assert!(matches!(
        from_serialized(&serde_json::json!({
            "__type": "airflow.timetables.assets.AssetOrTimeSchedule",
            "__var": {
                "asset_condition": {},
                "timetable": {"__type": "my.plugin.CustomTimetable", "__var": {}}
            }
        })),
        Err(TimetableError::Unsupported(_))
    ));
}

#[test]
fn data_interval_timetables_advance_past_a_colliding_last_interval() {
    // A schedule change can hand the timetable a last interval whose end realigns onto or before
    // its start; the reference retries one step instead of returning the same start again.
    let now = instant(1_768_003_200_000_000); // 2026-01-10T00:00:00Z
    let collided = interval(
        instant(1_767_571_200_000_000), // 2026-01-05T00:00:00Z
        instant(1_767_571_200_000_000),
    );
    let restriction = TimeRestriction {
        earliest: None,
        latest: None,
        catchup: true,
    };

    let cron = from_serialized(&serde_json::json!({
        "__type": "airflow.timetables.interval.CronDataIntervalTimetable",
        "__var": {"expression": "0 0 * * *", "timezone": "UTC"}
    }))
    .expect("cron data interval");
    let run = cron
        .next_run_info(Some(&collided), now, &restriction)
        .expect("schedule")
        .expect("retried run");
    assert_eq!(
        micros(run.logical_date.expect("logical date")),
        1_767_657_600_000_000
    ); // 2026-01-06T00:00:00Z
    assert_eq!(
        micros(run.data_interval_end.expect("interval end")),
        1_767_744_000_000_000
    ); // 2026-01-07

    let delta = from_serialized(&serde_json::json!({
        "__type": "airflow.timetables.interval.DeltaDataIntervalTimetable",
        "__var": {"delta": 86400.0}
    }))
    .expect("delta data interval");
    let run = delta
        .next_run_info(Some(&collided), now, &restriction)
        .expect("schedule")
        .expect("retried run");
    assert_eq!(
        micros(run.logical_date.expect("logical date")),
        1_767_657_600_000_000
    );
    assert_eq!(
        micros(run.data_interval_end.expect("interval end")),
        1_767_744_000_000_000
    );
}

#[test]
fn continuous_reschedules_a_future_interval_with_the_same_length() {
    // Reference: when the last interval ends in the future, start at the start date and keep the
    // previous interval's elapsed duration.
    let timetable = from_serialized(&serde_json::json!({
        "__type": "airflow.timetables.simple.ContinuousTimetable",
        "__var": {}
    }))
    .expect("continuous");
    let now = instant(1_767_225_600_000_000); // 2026-01-01T00:00:00Z
    let last = interval(
        instant(1_767_139_200_000_000), // 2025-12-31
        instant(1_767_398_400_000_000), // 2026-01-03
    );
    let restriction = TimeRestriction {
        earliest: Some(instant(1_767_225_600_000_000)),
        latest: None,
        catchup: true,
    };
    let run = timetable
        .next_run_info(Some(&last), now, &restriction)
        .expect("schedule")
        .expect("run");
    assert_eq!(
        micros(run.data_interval_start.expect("interval start")),
        1_767_225_600_000_000
    ); // 2026-01-01
    assert_eq!(
        micros(run.data_interval_end.expect("interval end")),
        1_767_484_800_000_000
    ); // 2026-01-04
}

#[test]
fn timetable_flags_match_the_protocol() {
    let cases = fixture();
    for case in cases["cases"].as_array().expect("cases") {
        if !case["supported"].as_bool().expect("supported") {
            continue;
        }
        let timetable = from_serialized(&case["serialized"]["timetable"]).expect("decode");
        let kind = case["type"].as_str().expect("type");
        let trivial = matches!(
            kind,
            "airflow.timetables.simple.NullTimetable"
                | "airflow.timetables.simple.OnceTimetable"
                | "airflow.timetables.simple.ContinuousTimetable"
                | "airflow.timetables.simple.AssetTriggeredTimetable"
                | "airflow.timetables.simple.PartitionedAssetTimetable"
                | "airflow.timetables.simple.PartitionedAtRuntime"
        );
        assert_eq!(timetable.is_periodic(), !trivial, "{}", case["dag_id"]);
        let schedulable = !matches!(
            kind,
            "airflow.timetables.simple.NullTimetable"
                | "airflow.timetables.simple.PartitionedAtRuntime"
        );
        assert_eq!(
            timetable.generates_runs(),
            schedulable,
            "{}",
            case["dag_id"]
        );
    }
}
