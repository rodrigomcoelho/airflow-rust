//! The recorded `GET /api/v2/assets` and `/assets/aliases` bodies, rebuilt from the seeded rows.
//!
//! `db.json` has no `asset_active`, `trigger` or `asset_event` rows: the recorder dumped only the
//! asset families. The golden still proves the nested order, because each list is rebuilt in the
//! order the fixture rows hold. The fixture is a slightly later snapshot than the response: asset
//! 35 (`test-asset`) was created after the recorder hit `/assets`, so it is asserted as the only
//! extra row instead of being compared away silently.

use std::collections::HashMap;

use airflow_assets::{
    Asset, AssetAlias, AssetAliasCollection, AssetCollection, AssetWatcher,
    DagScheduleAssetReference, LastAssetEvent, TaskInletAssetReference, TaskOutletAssetReference,
};
use chrono::DateTime;
use serde_json::Value;

const DB: &str = include_str!("fixtures/db.json");
const ASSETS_GOLDEN: &str = include_str!("fixtures/assets-golden.json");
const ALIASES_GOLDEN: &str = include_str!("fixtures/aliases-golden.json");

fn rows<'a>(db: &'a Value, key: &str) -> &'a [Value] {
    db[key].as_array().map(Vec::as_slice).unwrap_or(&[])
}

fn by_asset<'a>(db: &'a Value, key: &str) -> HashMap<i64, Vec<&'a Value>> {
    let mut out: HashMap<i64, Vec<&Value>> = HashMap::new();
    for row in rows(db, key) {
        let asset_id = row["asset_id"].as_i64().expect("fixture row has asset_id");
        out.entry(asset_id).or_default().push(row);
    }
    out
}

fn iso(value: &Value) -> String {
    let parsed = DateTime::parse_from_rfc3339(value.as_str().expect("fixture timestamp"))
        .expect("fixture timestamp parses")
        .to_utc();
    let base = parsed.format("%Y-%m-%dT%H:%M:%S").to_string();
    let micros = parsed.timestamp_subsec_micros();
    if micros == 0 {
        format!("{base}Z")
    } else {
        format!("{base}.{micros:06}Z")
    }
}

fn text(value: &Value, key: &str) -> String {
    value[key].as_str().expect("fixture string").to_string()
}

fn id(value: &Value) -> i64 {
    value["id"].as_i64().expect("fixture id")
}

fn reconstruct(db: &Value, keep: &[i64]) -> Vec<Asset> {
    let scheduled = by_asset(db, "scheduled");
    let producing = by_asset(db, "producing");
    let consuming = by_asset(db, "consuming");
    let mut assets = Vec::new();
    for row in rows(db, "assets") {
        let asset_id = id(row);
        if !keep.contains(&asset_id) {
            continue;
        }
        assets.push(Asset {
            id: asset_id as i32,
            name: text(row, "name"),
            uri: text(row, "uri"),
            group: text(row, "group"),
            extra: row["extra"].clone(),
            created_at: iso(&row["created_at"]),
            updated_at: iso(&row["updated_at"]),
            scheduled_dags: scheduled
                .get(&asset_id)
                .map(|refs| {
                    refs.iter()
                        .map(|row| DagScheduleAssetReference {
                            dag_id: text(row, "dag_id"),
                            created_at: iso(&row["created_at"]),
                            updated_at: iso(&row["updated_at"]),
                            team_name: None,
                        })
                        .collect()
                })
                .unwrap_or_default(),
            producing_tasks: producing
                .get(&asset_id)
                .map(|refs| {
                    refs.iter()
                        .map(|row| TaskOutletAssetReference {
                            dag_id: text(row, "dag_id"),
                            task_id: text(row, "task_id"),
                            created_at: iso(&row["created_at"]),
                            updated_at: iso(&row["updated_at"]),
                            team_name: None,
                        })
                        .collect()
                })
                .unwrap_or_default(),
            consuming_tasks: consuming
                .get(&asset_id)
                .map(|refs| {
                    refs.iter()
                        .map(|row| TaskInletAssetReference {
                            dag_id: text(row, "dag_id"),
                            task_id: text(row, "task_id"),
                            created_at: iso(&row["created_at"]),
                            updated_at: iso(&row["updated_at"]),
                        })
                        .collect()
                })
                .unwrap_or_default(),
            aliases: Vec::new(),
            watchers: Vec::<AssetWatcher>::new(),
            last_asset_event: LastAssetEvent {
                id: None,
                timestamp: None,
            },
        });
    }
    assets
}

/// The recorder replaces every datetime with `[..]`.
fn normalize(value: &mut Value) {
    match value {
        Value::Object(map) => {
            for (key, item) in map.iter_mut() {
                if matches!(
                    key.as_str(),
                    "created_at" | "updated_at" | "created_date" | "timestamp"
                ) && item.is_string()
                {
                    *item = Value::String("[..]".to_string());
                } else {
                    normalize(item);
                }
            }
        }
        Value::Array(items) => items.iter_mut().for_each(normalize),
        _ => {}
    }
}

fn normalized(value: &Value) -> String {
    let mut value = value.clone();
    normalize(&mut value);
    serde_json::to_string(&value).expect("normalised body serialises")
}

#[test]
fn assets_match_the_recorded_body() {
    let db: Value = serde_json::from_str(DB).expect("db fixture parses");
    let golden: Value = serde_json::from_str(ASSETS_GOLDEN).expect("assets golden parses");

    for key in ["aliases_assets", "watchers", "events"] {
        assert!(rows(&db, key).is_empty(), "fixture has no {key} rows");
    }

    let golden_ids: Vec<i64> = rows(&golden, "assets").iter().map(id).collect();
    let fixture_ids: Vec<i64> = rows(&db, "assets").iter().map(id).collect();
    let extra: Vec<i64> = fixture_ids
        .iter()
        .copied()
        .filter(|id| !golden_ids.contains(id))
        .collect();
    // The dump ran after the snapshot: `test-asset` (35) and its references were created then.
    assert_eq!(extra, vec![35], "only the later-created asset is extra");

    let collection = AssetCollection {
        assets: reconstruct(&db, &golden_ids),
        total_entries: golden["total_entries"].as_i64().expect("total_entries"),
    };
    assert_eq!(collection.assets.len(), golden_ids.len());

    let ours: Value = serde_json::from_str(&collection.to_json()).expect("body parses");
    assert_eq!(normalized(&ours), normalized(&golden));
}

#[test]
fn asset_detail_matches_the_recorded_list_entry() {
    let db: Value = serde_json::from_str(DB).expect("db fixture parses");
    let golden: Value = serde_json::from_str(ASSETS_GOLDEN).expect("assets golden parses");

    let detail = reconstruct(&db, &[1]);
    assert_eq!(detail.len(), 1, "the fixture holds asset 1");
    let ours = serde_json::to_value(&detail[0]).expect("asset serialises");

    let expected = rows(&golden, "assets")
        .iter()
        .find(|row| id(row) == 1)
        .expect("the golden holds asset 1");
    assert_eq!(normalized(&ours), normalized(expected));
    // The single-asset body carries the same nested lists and the always-object last event.
    assert_eq!(ours["scheduled_dags"].as_array().map(Vec::len), Some(1));
    assert_eq!(ours["producing_tasks"].as_array().map(Vec::len), Some(1));
    assert_eq!(ours["consuming_tasks"], serde_json::json!([]));
    assert_eq!(ours["aliases"], serde_json::json!([]));
    assert_eq!(ours["watchers"], serde_json::json!([]));
    assert_eq!(
        ours["last_asset_event"],
        serde_json::json!({"id": null, "timestamp": null})
    );
}

#[test]
fn aliases_match_the_recorded_body() {
    let db: Value = serde_json::from_str(DB).expect("db fixture parses");
    let golden: Value = serde_json::from_str(ALIASES_GOLDEN).expect("aliases golden parses");

    let asset_aliases: Vec<AssetAlias> = rows(&db, "aliases")
        .iter()
        .map(|row| AssetAlias {
            id: id(row) as i32,
            name: text(row, "name"),
            group: text(row, "group"),
        })
        .collect();
    let collection = AssetAliasCollection {
        asset_aliases,
        total_entries: golden["total_entries"].as_i64().expect("total_entries"),
    };
    assert_eq!(
        collection.to_json(),
        serde_json::to_string(&golden).expect("golden serialises")
    );
}
