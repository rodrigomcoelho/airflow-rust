//! Versioning against a migrated scratch database.
//!
//! `harness/dagproc/serialized.sh` migrates it and runs this test with `DAGSERIALIZED_DSN`.

use airflow_daghash::hash;
use airflow_serialized::{DagWrite, Outcome, write_dag_pool};
use serde_json::{Value, json};

async fn insert_dag(pool: &sqlx::PgPool, dag_id: &str, bundle_name: &str, fileloc: &str) {
    sqlx::query(
        r#"
        insert into dag (dag_id, is_paused, is_stale, bundle_name, fileloc, timetable_type,
                         partition_mapper_info, max_active_tasks, max_consecutive_failed_dag_runs,
                         has_task_concurrency_limits)
        values ($1, true, false, $2, $3, 'airflow.timetables.simple.NullTimetable', '[]', 16, 0, false)
        "#,
    )
    .bind(dag_id)
    .bind(bundle_name)
    .bind(fileloc)
    .execute(pool)
    .await
    .expect("dag row");
}

#[tokio::test]
#[ignore = "needs a migrated scratch database in DAGSERIALIZED_DSN"]
async fn versions_all_documents() {
    let dsn = std::env::var("DAGSERIALIZED_DSN").expect("DAGSERIALIZED_DSN");
    let pool = sqlx::PgPool::connect(&dsn).await.expect("connect");
    sqlx::query("truncate dag cascade")
        .execute(&pool)
        .await
        .expect("truncate");

    let serialized: Vec<Value> = serde_json::from_str(include_str!(
        "../../airflow-dagrow/tests/fixtures/serialized.json"
    ))
    .expect("serialized fixture");
    let dag_rows: Vec<Value> = serde_json::from_str(include_str!(
        "../../airflow-dagrow/tests/fixtures/dag-rows.json"
    ))
    .expect("dag rows");
    let versions: Vec<Value> =
        serde_json::from_str(include_str!("fixtures/dag-versions.json")).expect("versions fixture");
    let hashes: Vec<Value> = serde_json::from_str(include_str!(
        "../../airflow-daghash/tests/fixtures/dag-hashes.json"
    ))
    .expect("hashes fixture");

    let dag_row = |dag_id: &str| {
        dag_rows
            .iter()
            .find(|row| row["dag_id"].as_str() == Some(dag_id))
            .expect("dag row")
    };
    let bundle = |dag_id: &str| {
        dag_row(dag_id)["bundle_name"]
            .as_str()
            .unwrap_or_default()
            .to_string()
    };
    let fileloc = |dag_id: &str| {
        dag_row(dag_id)["fileloc"]
            .as_str()
            .unwrap_or_default()
            .to_string()
    };

    for bundle_name in ["dags-folder", "example_dags"] {
        sqlx::query("insert into dag_bundle (name, active, template_params) values ($1, true, '{}') on conflict do nothing")
            .bind(bundle_name)
            .execute(&pool)
            .await
            .expect("bundle");
    }
    for row in &dag_rows {
        let bundle_name = row["bundle_name"].as_str().unwrap_or_default();
        sqlx::query("insert into dag_bundle (name, active, template_params) values ($1, true, '{}') on conflict do nothing")
            .bind(bundle_name)
            .execute(&pool)
            .await
            .expect("bundle");
    }
    for entry in &serialized {
        let dag_id = entry["dag_id"].as_str().expect("dag id");
        insert_dag(&pool, dag_id, &bundle(dag_id), &fileloc(dag_id)).await;
    }

    let mut created = 0;
    for entry in &serialized {
        let dag_id = entry["dag_id"].as_str().expect("dag id");
        let outcome = write_dag_pool(
            &pool,
            &DagWrite {
                dag_id,
                bundle_name: &bundle(dag_id),
                bundle_version: None,
                version_data: None,
                data: &entry["data"],
                fileloc: &fileloc(dag_id),
                source_code: &format!("# {dag_id}\n"),
                language: "python",
                min_update_interval: None,
            },
        )
        .await
        .expect("write");
        assert_eq!(outcome, Outcome::Versioned(1), "{dag_id}");
        created += 1;
    }
    assert_eq!(created, 122);

    // Every version is the seed's version 1, with the seed's bundle.
    let written: Vec<(String, i32, Option<String>)> = sqlx::query_as(
        "select dag_id, version_number, bundle_name from dag_version order by dag_id",
    )
    .fetch_all(&pool)
    .await
    .expect("versions");
    assert_eq!(written.len(), versions.len());
    for (dag_id, version_number, bundle_name) in &written {
        let expected = versions
            .iter()
            .find(|row| row["dag_id"].as_str() == Some(dag_id))
            .expect("expected version");
        assert_eq!(
            *version_number,
            expected["version_number"].as_i64().unwrap_or(0) as i32
        );
        assert_eq!(bundle_name.as_deref(), expected["bundle_name"].as_str());
    }

    // The hash matches the reference for every document but the deadline one (ADR-040).
    let stored: Vec<(String, String)> =
        sqlx::query_as("select dag_id, dag_hash from serialized_dag order by dag_id")
            .fetch_all(&pool)
            .await
            .expect("hashes");
    assert_eq!(stored.len(), 122);
    for (dag_id, stored_hash) in &stored {
        if dag_id == "example_deadline_alert" {
            continue;
        }
        let expected = hashes
            .iter()
            .find(|row| row["dag_id"].as_str() == Some(dag_id.as_str()))
            .expect("expected hash");
        assert_eq!(
            stored_hash,
            expected["dag_hash"].as_str().unwrap_or_default(),
            "{dag_id}"
        );
    }

    // One code row per version.
    let codes: i64 = sqlx::query_scalar("select count(*) from dag_code")
        .fetch_one(&pool)
        .await
        .expect("codes");
    assert_eq!(codes, 122);

    // Second pass: nothing to do.
    for entry in &serialized {
        let dag_id = entry["dag_id"].as_str().expect("dag id");
        let outcome = write_dag_pool(
            &pool,
            &DagWrite {
                dag_id,
                bundle_name: &bundle(dag_id),
                bundle_version: None,
                version_data: None,
                data: &entry["data"],
                fileloc: &fileloc(dag_id),
                source_code: &format!("# {dag_id}\n"),
                language: "python",
                min_update_interval: None,
            },
        )
        .await
        .expect("rewrite");
        assert_eq!(outcome, Outcome::Unchanged, "{dag_id}");
    }

    // A changed document with no task instance pinned updates the same version in place.
    let entry = serialized
        .iter()
        .find(|entry| entry["dag_id"].as_str() == Some("canary"))
        .expect("canary");
    let mut changed = entry["data"].clone();
    changed["dag"]["description"] = json!("updated in place");
    let outcome = write_dag_pool(
        &pool,
        &DagWrite {
            dag_id: "canary",
            bundle_name: "dags-folder",
            bundle_version: None,
            version_data: None,
            data: &changed,
            fileloc: "/opt/airflow/dags/canary.py",
            source_code: "# canary\n",
            language: "python",
            min_update_interval: None,
        },
    )
    .await
    .expect("in place");
    assert_eq!(outcome, Outcome::Updated);
    let (version_number, stored_hash): (i32, String) = sqlx::query_as(
        "select v.version_number, s.dag_hash from serialized_dag s join dag_version v on v.id = s.dag_version_id where s.dag_id = 'canary'",
    )
    .fetch_one(&pool)
    .await
    .expect("row");
    assert_eq!(version_number, 1);
    assert_eq!(stored_hash, hash(&changed));

    // With a task instance pinned to the version, the next change creates version 2.
    sqlx::query(
        "insert into dag_run (dag_id, run_id, run_type, run_after) values ('canary', 'pinned', 'manual', now())",
    )
    .execute(&pool)
    .await
    .expect("run");
    let version_id: String = sqlx::query_scalar(
        "select id::text from dag_version where dag_id = 'canary' order by version_number desc limit 1",
    )
    .fetch_one(&pool)
    .await
    .expect("version");
    sqlx::query(
        r#"
        insert into task_instance (id, task_id, dag_id, run_id, try_number, pool, pool_slots, dag_version_id)
        values ($1::uuid, 'bash', 'canary', 'pinned', 1, 'default_pool', 1, $2::uuid)
        "#,
    )
    .bind(uuid::Uuid::now_v7().to_string())
    .bind(&version_id)
    .execute(&pool)
    .await
    .expect("ti");
    changed["dag"]["description"] = json!("new version");
    let outcome = write_dag_pool(
        &pool,
        &DagWrite {
            dag_id: "canary",
            bundle_name: "dags-folder",
            bundle_version: None,
            version_data: None,
            data: &changed,
            fileloc: "/opt/airflow/dags/canary.py",
            source_code: "# canary\n",
            language: "python",
            min_update_interval: None,
        },
    )
    .await
    .expect("new version");
    assert_eq!(outcome, Outcome::Versioned(2));
    let count: i64 = sqlx::query_scalar("select count(*) from dag_version where dag_id = 'canary'")
        .fetch_one(&pool)
        .await
        .expect("count");
    assert_eq!(count, 2);
    println!("serialized: 122 versions written, idempotent, in-place and pinned branches");

    // A new bundle version bypasses `min_serialized_dag_update_interval`; a changed document in
    // the same version is still throttled.
    changed["dag"]["description"] = json!("bundle v1");
    let outcome = write_dag_pool(
        &pool,
        &DagWrite {
            dag_id: "canary",
            bundle_name: "dags-folder",
            bundle_version: Some("v1"),
            version_data: None,
            data: &changed,
            fileloc: "/opt/airflow/dags/canary.py",
            source_code: "# canary\n",
            language: "python",
            min_update_interval: None,
        },
    )
    .await
    .expect("bundle v1");
    assert_eq!(outcome, Outcome::Updated);
    changed["dag"]["description"] = json!("throttled inside v1");
    let outcome = write_dag_pool(
        &pool,
        &DagWrite {
            dag_id: "canary",
            bundle_name: "dags-folder",
            bundle_version: Some("v1"),
            version_data: None,
            data: &changed,
            fileloc: "/opt/airflow/dags/canary.py",
            source_code: "# canary\n",
            language: "python",
            min_update_interval: Some(3600.0),
        },
    )
    .await
    .expect("throttled");
    assert_eq!(outcome, Outcome::Unchanged);
    changed["dag"]["description"] = json!("bundle v2");
    let outcome = write_dag_pool(
        &pool,
        &DagWrite {
            dag_id: "canary",
            bundle_name: "dags-folder",
            bundle_version: Some("v2"),
            version_data: None,
            data: &changed,
            fileloc: "/opt/airflow/dags/canary.py",
            source_code: "# canary\n",
            language: "python",
            min_update_interval: Some(3600.0),
        },
    )
    .await
    .expect("bundle v2");
    assert_eq!(outcome, Outcome::Updated);
    let stored_version: Option<String> = sqlx::query_scalar(
        "select bundle_version from dag_version where dag_id = 'canary' order by version_number desc limit 1",
    )
    .fetch_one(&pool)
    .await
    .expect("stored version");
    assert_eq!(stored_version.as_deref(), Some("v2"));
}
