//! Writes all 122 documents into a migrated scratch database.
//!
//! `harness/dagproc/write.sh` creates and migrates the database, runs this test, then diffs the
//! rows with the recorded `dag` golden (fixtures shared with `golden.rs`).

use airflow_dagrow::write::{Facts, NextRun, sync_tags_many, upsert_dag};
use airflow_dagrow::{project, to_json};
use serde_json::Value;

fn iso(value: &Value, key: &str) -> Option<chrono::DateTime<chrono::Utc>> {
    value
        .get(key)
        .and_then(Value::as_str)
        .and_then(|text| text.parse().ok())
}

#[tokio::test]
#[ignore = "needs a migrated scratch database in DAGWRITE_DSN"]
async fn writes_all_rows() {
    let dsn = std::env::var("DAGWRITE_DSN").expect("DAGWRITE_DSN");
    let pool = sqlx::PgPool::connect(&dsn).await.expect("connect");
    sqlx::query("truncate dag cascade")
        .execute(&pool)
        .await
        .expect("truncate");

    let serialized: Vec<Value> =
        serde_json::from_str(include_str!("fixtures/serialized.json")).expect("serialized fixture");
    let rows: Vec<Value> =
        serde_json::from_str(include_str!("fixtures/dag-rows.json")).expect("dag rows fixture");
    let golden: std::collections::HashMap<&str, &Value> = rows
        .iter()
        .map(|row| (row["dag_id"].as_str().unwrap_or_default(), row))
        .collect();

    // `sync_bundles_to_db` writes these before any DAG; the foreign key needs them.
    for bundle in ["dags-folder", "example_dags"] {
        sqlx::query(
            "insert into dag_bundle (name, active, template_params) values ($1, true, '{}') on conflict do nothing",
        )
        .bind(bundle)
        .execute(&pool)
        .await
        .expect("bundle");
    }
    for row in &rows {
        let bundle = row["bundle_name"].as_str().unwrap_or_default();
        sqlx::query(
            "insert into dag_bundle (name, active, template_params) values ($1, true, '{}') on conflict do nothing",
        )
        .bind(bundle)
        .execute(&pool)
        .await
        .expect("bundle");
    }

    for entry in &serialized {
        let dag_id = entry["dag_id"].as_str().expect("dag id");
        let data = &entry["data"];
        let row = project(data).expect("project");
        let recorded = golden.get(dag_id).expect("golden row");
        let facts = Facts {
            bundle_name: recorded["bundle_name"]
                .as_str()
                .unwrap_or_default()
                .to_string(),
            bundle_version: recorded["bundle_version"].as_str().map(str::to_string),
            fileloc: recorded["fileloc"].as_str().unwrap_or_default().to_string(),
            relative_fileloc: recorded["relative_fileloc"].as_str().map(str::to_string),
            last_parse_duration: recorded["last_parse_duration"].as_f64(),
            has_import_errors: false,
            exceeds_max_non_backfill: recorded["exceeds_max_non_backfill"]
                .as_bool()
                .unwrap_or(false),
            is_paused_at_creation: true,
            is_paused_upon_creation: data["dag"]
                .get("is_paused_upon_creation")
                .and_then(Value::as_bool),
            next: Some(NextRun {
                logical_date: iso(recorded, "next_dagrun"),
                data_interval_start: iso(recorded, "next_dagrun_data_interval_start"),
                data_interval_end: iso(recorded, "next_dagrun_data_interval_end"),
                create_after: iso(recorded, "next_dagrun_create_after"),
                partition_key: recorded["next_dagrun_partition_key"]
                    .as_str()
                    .map(str::to_string),
                partition_date: iso(recorded, "next_dagrun_partition_date"),
            }),
        };
        let tags: Vec<String> = data["dag"]["tags"]
            .as_array()
            .map(|tags| {
                tags.iter()
                    .filter_map(Value::as_str)
                    .map(str::to_string)
                    .collect()
            })
            .unwrap_or_default();

        let mut tx = pool.begin().await.expect("transaction");
        upsert_dag(&mut tx, dag_id, &row, &facts)
            .await
            .expect("upsert");
        sync_tags_many(&mut tx, &[(dag_id.to_string(), tags)])
            .await
            .expect("tags");
        tx.commit().await.expect("commit");
    }

    // A re-parse must overwrite what the document owns and leave the deployment's pause state.
    sqlx::query("update dag set is_paused = false, description = 'stale' where dag_id = 'canary'")
        .execute(&pool)
        .await
        .expect("mark");
    let entry = serialized
        .iter()
        .find(|entry| entry["dag_id"].as_str() == Some("canary"))
        .expect("canary");
    let row = project(&entry["data"]).expect("project canary");
    let recorded = golden.get("canary").expect("canary golden");
    let facts = Facts {
        bundle_name: recorded["bundle_name"]
            .as_str()
            .unwrap_or_default()
            .to_string(),
        bundle_version: None,
        fileloc: recorded["fileloc"].as_str().unwrap_or_default().to_string(),
        relative_fileloc: recorded["relative_fileloc"].as_str().map(str::to_string),
        last_parse_duration: recorded["last_parse_duration"].as_f64(),
        has_import_errors: false,
        exceeds_max_non_backfill: false,
        is_paused_at_creation: true,
        is_paused_upon_creation: None,
        next: None,
    };
    let mut tx = pool.begin().await.expect("transaction");
    upsert_dag(&mut tx, "canary", &row, &facts)
        .await
        .expect("re-upsert");
    tx.commit().await.expect("commit");
    let state: (bool, Option<String>) =
        sqlx::query_as("select is_paused, description from dag where dag_id = 'canary'")
            .fetch_one(&pool)
            .await
            .expect("state");
    assert!(!state.0, "a re-parse reverted is_paused");
    assert_eq!(
        state.1.as_deref(),
        Some("End-to-end canary for the Rust stack")
    );

    // `to_json` is the wire shape the daemon logs; the same row must round-trip.
    let json: Value = serde_json::from_str(&to_json(&row).expect("to_json")).expect("parse");
    assert_eq!(json["owners"], row.owners);
}
