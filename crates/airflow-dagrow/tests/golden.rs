//! The 122 `serialized_dag.data` documents projected onto the recorded `dag` rows.
//!
//! `asset_expression` is compared after removing the `asset.id` keys that
//! `DagModelOperation.update_dag_asset_expression` injects from the `asset` table. The single
//! `deadline` row is asserted as the documented gap: the document only carries `deadline_alert`
//! UUIDs, while the row carries the inline definitions.

use std::collections::BTreeMap;

use airflow_dagrow::{project, to_json};
use serde_json::{Map, Value};

const SERIALIZED: &str = include_str!("fixtures/serialized.json");
const ROWS: &str = include_str!("fixtures/dag-rows.json");

const COLUMNS: [&str; 18] = [
    "description",
    "owners",
    "dag_display_name",
    "timetable_type",
    "timetable_summary",
    "timetable_description",
    "timetable_partitioned",
    "timetable_periodic",
    "timetable_asset_gated",
    "partition_mapper_info",
    "asset_expression",
    "deadline",
    "max_active_tasks",
    "max_active_runs",
    "max_consecutive_failed_dag_runs",
    "has_task_concurrency_limits",
    "fail_fast",
    "allowed_run_types",
];

fn strip_asset_ids(value: &mut Value) {
    match value {
        Value::Object(map) => {
            map.remove("id");
            for child in map.values_mut() {
                strip_asset_ids(child);
            }
        }
        Value::Array(items) => {
            for item in items {
                strip_asset_ids(item);
            }
        }
        _ => {}
    }
}

fn text(value: &Value) -> Option<String> {
    value.as_str().map(str::to_owned)
}

#[test]
fn projects_all_122_rows() {
    let serialized: Value = serde_json::from_str(SERIALIZED).expect("serialized fixture");
    let recorded: Value = serde_json::from_str(ROWS).expect("rows fixture");
    let serialized = serialized
        .as_array()
        .expect("serialized fixture is an array");
    let recorded = recorded.as_array().expect("rows fixture is an array");
    assert_eq!(serialized.len(), 122);
    assert_eq!(recorded.len(), 122);

    let golden: BTreeMap<String, &Value> = recorded
        .iter()
        .map(|row| {
            (
                row["dag_id"].as_str().expect("golden dag_id").to_owned(),
                row,
            )
        })
        .collect();
    assert_eq!(golden.len(), 122);

    let mut entries: Vec<&Value> = serialized.iter().collect();
    entries.sort_by_key(|entry| entry["dag_id"].as_str().unwrap_or_default());

    let mut compared = 0;
    let mut equal_with_documented_gaps = 0;
    let mut strict = 0;
    let mut deadline_gaps = 0;
    let mut asset_id_gaps = 0;
    let mut assumed_timetables = 0;
    let mut unresolved_timetables = 0;

    for entry in entries {
        let dag_id = entry["dag_id"].as_str().expect("serialized dag_id");
        let row = project(&entry["data"]).expect("projection");
        let expected = golden.get(dag_id).expect("recorded row");
        compared += 1;

        assert_eq!(row.description, text(&expected["description"]), "{dag_id}");
        assert_eq!(row.owners, expected["owners"].as_str().unwrap(), "{dag_id}");
        assert_eq!(
            row.dag_display_name,
            text(&expected["dag_display_name"]),
            "{dag_id}"
        );
        assert_eq!(
            row.timetable_type,
            expected["timetable_type"].as_str().unwrap(),
            "{dag_id}"
        );
        assert_eq!(
            row.timetable_summary,
            text(&expected["timetable_summary"]),
            "{dag_id}"
        );
        assert_eq!(
            row.timetable_description,
            text(&expected["timetable_description"]),
            "{dag_id}"
        );
        assert_eq!(
            row.timetable_partitioned,
            expected["timetable_partitioned"].as_bool().unwrap(),
            "{dag_id}"
        );
        assert_eq!(
            row.timetable_periodic,
            expected["timetable_periodic"].as_bool().unwrap(),
            "{dag_id}"
        );
        assert_eq!(
            row.timetable_asset_gated,
            expected["timetable_asset_gated"].as_bool().unwrap(),
            "{dag_id}"
        );
        assert_eq!(
            serde_json::to_value(&row.partition_mapper_info).unwrap(),
            expected["partition_mapper_info"],
            "{dag_id}"
        );
        assert_eq!(
            row.max_active_tasks,
            expected["max_active_tasks"].as_i64().unwrap(),
            "{dag_id}"
        );
        assert_eq!(
            row.max_active_runs,
            expected["max_active_runs"].as_i64().unwrap(),
            "{dag_id}"
        );
        assert_eq!(
            row.max_consecutive_failed_dag_runs,
            expected["max_consecutive_failed_dag_runs"]
                .as_i64()
                .unwrap(),
            "{dag_id}"
        );
        assert_eq!(
            row.has_task_concurrency_limits,
            expected["has_task_concurrency_limits"].as_bool().unwrap(),
            "{dag_id}"
        );
        assert_eq!(
            row.fail_fast,
            expected["fail_fast"].as_bool().unwrap(),
            "{dag_id}"
        );
        assert_eq!(
            serde_json::to_value(&row.allowed_run_types).unwrap(),
            expected["allowed_run_types"],
            "{dag_id}"
        );

        let mut expected_expression = expected["asset_expression"].clone();
        strip_asset_ids(&mut expected_expression);
        assert_eq!(
            row.asset_expression.as_ref(),
            (!expected_expression.is_null()).then_some(&expected_expression),
            "{dag_id} asset_expression"
        );

        if row.gaps.deadline_unresolved {
            assert_eq!(row.deadline, None, "{dag_id} deadline");
            assert!(
                expected["deadline"].is_array(),
                "{dag_id}: only the UUID-list case is a gap"
            );
            deadline_gaps += 1;
        } else {
            assert_eq!(
                row.deadline.as_ref(),
                (!expected["deadline"].is_null()).then_some(&expected["deadline"]),
                "{dag_id} deadline"
            );
        }

        if row.gaps.asset_expression_ids_missing {
            asset_id_gaps += 1;
        }
        if row.gaps.timetable_assumed {
            assumed_timetables += 1;
        }
        if row.gaps.timetable_unresolved {
            unresolved_timetables += 1;
        }

        // The full row, in DB column names, against the recorded columns.
        let mut projected: Value =
            serde_json::from_str(&to_json(&row).expect("serialize")).expect("projected JSON");
        assert_eq!(projected.as_object().unwrap().len(), COLUMNS.len());
        let mut expected_row = Map::new();
        for column in COLUMNS {
            assert!(
                projected.get(column).is_some(),
                "{dag_id}: {column} missing from to_json"
            );
            expected_row.insert(column.to_owned(), expected[column].clone());
        }
        let strict_row = Value::Object(expected_row.clone());
        strip_asset_ids(&mut expected_row["asset_expression"]);
        let expected_row = Value::Object(expected_row);

        if projected == strict_row {
            strict += 1;
        }
        if row.gaps.deadline_unresolved {
            projected["deadline"] = expected["deadline"].clone();
        }
        assert_eq!(projected, expected_row, "{dag_id}: full row");
        equal_with_documented_gaps += 1;
    }

    assert_eq!(compared, 122);
    assert_eq!(equal_with_documented_gaps, 122);
    // The 23 rows with an `asset` object and the one `deadline` row are the only strict misses.
    assert_eq!(strict, 98);
    assert_eq!(deadline_gaps, 1);
    assert_eq!(asset_id_gaps, 23);
    assert_eq!(assumed_timetables, 1);
    assert_eq!(unresolved_timetables, 0);
}
