//! Compressed `serialized_dag` rows against a migrated scratch database (`DAGSERIALIZED_DSN`).

use std::io::Write;

use airflow_serialized::{DagWrite, Outcome, write_dag_pool};
use chrono::{DateTime, Utc};
use flate2::Compression;
use flate2::write::ZlibEncoder;
use serde_json::{Value, json};
use sqlx::{PgPool, Row};

type StoredRow = (String, Option<sqlx::types::Json<Value>>, Option<Vec<u8>>);

async fn connect() -> PgPool {
    let dsn = std::env::var("DAGSERIALIZED_DSN").expect("DAGSERIALIZED_DSN");
    PgPool::connect(&dsn).await.expect("connect")
}

fn compress(value: &Value) -> Vec<u8> {
    compress_bytes(&serde_json::to_vec(value).expect("json"))
}

fn compress_bytes(bytes: &[u8]) -> Vec<u8> {
    let mut encoder = ZlibEncoder::new(Vec::new(), Compression::default());
    encoder.write_all(bytes).expect("compress");
    encoder.finish().expect("finish")
}

fn ts(value: &str) -> DateTime<Utc> {
    DateTime::parse_from_rfc3339(value)
        .expect("timestamp")
        .with_timezone(&Utc)
}

async fn reset(pool: &PgPool) {
    sqlx::query("truncate dag cascade")
        .execute(pool)
        .await
        .expect("truncate");
}

async fn insert_dag(pool: &PgPool, dag_id: &str) {
    sqlx::query(
        "insert into dag_bundle (name, active, template_params) values ('dags-folder', true, '{}') on conflict do nothing",
    )
    .execute(pool)
    .await
    .expect("bundle");
    sqlx::query(
        r#"
        insert into dag (dag_id, is_paused, is_stale, bundle_name, fileloc, timetable_type,
                         partition_mapper_info, max_active_tasks, max_consecutive_failed_dag_runs,
                         has_task_concurrency_limits)
        values ($1, true, false, 'dags-folder', $2, 'airflow.timetables.simple.NullTimetable',
                '[]', 16, 0, false)
        "#,
    )
    .bind(dag_id)
    .bind(format!("/opt/airflow/dags/{dag_id}.py"))
    .execute(pool)
    .await
    .expect("dag row");
}

async fn insert_version(
    pool: &PgPool,
    id: &str,
    dag_id: &str,
    version_number: i32,
    bundle_version: Option<&str>,
    version_data: None,
    created_at: DateTime<Utc>,
    last_updated: DateTime<Utc>,
) {
    sqlx::query(
        r#"
        insert into dag_version (id, version_number, dag_id, bundle_name, bundle_version,
                                 version_data, created_at, last_updated)
        values ($1::uuid, $2, $3, 'dags-folder', $4, null, $5, $6)
        "#,
    )
    .bind(id)
    .bind(version_number)
    .bind(dag_id)
    .bind(bundle_version)
    .bind(created_at)
    .bind(last_updated)
    .execute(pool)
    .await
    .expect("dag_version row");
}

#[allow(clippy::too_many_arguments)]
async fn insert_serialized(
    pool: &PgPool,
    id: &str,
    dag_id: &str,
    version_id: &str,
    data: Option<&Value>,
    compressed: Option<Vec<u8>>,
    hash: &str,
    created_at: DateTime<Utc>,
    last_updated: DateTime<Utc>,
) {
    // Airflow writes JSON null (not SQL NULL) in `data` for a compressed row.
    let data = data
        .cloned()
        .or_else(|| compressed.as_ref().map(|_| Value::Null));
    sqlx::query(
        r#"
        insert into serialized_dag (id, dag_id, data, data_compressed, created_at, last_updated,
                                    dag_hash, dag_version_id)
        values ($1::uuid, $2, $3, $4, $5, $6, $7, $8::uuid)
        "#,
    )
    .bind(id)
    .bind(dag_id)
    .bind(data.map(sqlx::types::Json))
    .bind(compressed)
    .bind(created_at)
    .bind(last_updated)
    .bind(hash)
    .bind(version_id)
    .execute(pool)
    .await
    .expect("serialized_dag row");
}

#[tokio::test]
#[ignore = "needs a migrated scratch database in DAGSERIALIZED_DSN"]
async fn sweep_rewrites_all_versions_and_preserves_metadata() {
    let pool = connect().await;
    reset(&pool).await;
    insert_dag(&pool, "sweep_probe").await;
    let rows = [
        (
            "00000000-0000-4000-8000-000000000101",
            1,
            json!({"__version": 3, "dag": {"dag_id": "sweep_probe", "tasks": []}}),
        ),
        (
            "00000000-0000-4000-8000-000000000102",
            2,
            json!({"__version": 3, "dag": {"dag_id": "sweep_probe", "tasks": [{"__var": {"task_id": "a"}}]}}),
        ),
    ];
    let mut expected = Vec::new();
    for (index, (version_id, version_number, data)) in rows.iter().enumerate() {
        insert_version(
            &pool,
            version_id,
            "sweep_probe",
            *version_number,
            None,
            ts("2026-01-01T00:00:00Z"),
            ts("2026-01-02T00:00:00Z"),
        )
        .await;
        let serialized_id = format!("00000000-0000-4000-8000-00000000000{index}");
        let hash = format!("{:032x}", index + 1);
        insert_serialized(
            &pool,
            &serialized_id,
            "sweep_probe",
            version_id,
            None,
            Some(compress(data)),
            &hash,
            ts("2026-01-03T00:00:00Z"),
            ts("2026-01-04T00:00:00Z"),
        )
        .await;
        expected.push((serialized_id, hash, data.clone()));
    }
    let metadata = || async {
        sqlx::query_as::<_, (String, String, DateTime<Utc>, DateTime<Utc>)>(
            "select id::text, dag_hash, created_at, last_updated from serialized_dag order by id",
        )
        .fetch_all(&pool)
        .await
        .expect("metadata")
    };
    let before = metadata().await;

    let (first, second) = tokio::join!(
        airflow_db::decompress_serialized_dags(&pool),
        airflow_db::decompress_serialized_dags(&pool),
    );
    let first = first.expect("first sweep");
    let second = second.expect("second sweep");
    assert_eq!(
        first + second,
        2,
        "two concurrent sweeps rewrite each row once"
    );

    let stored: Vec<StoredRow> =
        sqlx::query_as("select id::text, data, data_compressed from serialized_dag order by id")
            .fetch_all(&pool)
            .await
            .expect("stored");
    for (index, (id, hash, data)) in expected.iter().enumerate() {
        let row = &stored[index];
        assert_eq!(row.0, *id);
        assert_eq!(row.1.as_ref().map(|value| &value.0), Some(data));
        assert!(row.2.is_none());
        assert_eq!(before[index].1, *hash);
    }
    assert_eq!(metadata().await, before);
    let versions: i64 = sqlx::query_scalar("select count(*) from dag_version where dag_id = $1")
        .bind("sweep_probe")
        .fetch_one(&pool)
        .await
        .expect("versions");
    assert_eq!(versions, 2);
    assert_eq!(
        airflow_db::decompress_serialized_dags(&pool)
            .await
            .expect("idempotent"),
        0
    );
    println!("compressed sweep: concurrent rewrite preserved ids, hashes and timestamps");
}

#[tokio::test]
#[ignore = "needs a migrated scratch database in DAGSERIALIZED_DSN"]
async fn sweep_skips_corrupt_and_nul_rows_without_losing_them() {
    let pool = connect().await;
    reset(&pool).await;
    insert_dag(&pool, "bad_probe").await;
    let valid = json!({"__version": 3, "dag": {"dag_id": "good", "tasks": []}});
    let nul = json!({"__version": 3, "dag": {"dag_id": "nul", "doc_md": "a\u{0}b"}});
    let rows: [(&str, Vec<u8>, bool); 3] = [
        (
            "00000000-0000-4000-8000-000000000201",
            compress(&valid),
            true,
        ),
        (
            "00000000-0000-4000-8000-000000000202",
            b"not zlib".to_vec(),
            false,
        ),
        (
            "00000000-0000-4000-8000-000000000203",
            compress(&nul),
            false,
        ),
    ];
    for (index, (version_id, blob, _)) in rows.iter().enumerate() {
        insert_version(
            &pool,
            version_id,
            "bad_probe",
            index as i32 + 1,
            None,
            ts("2026-01-01T00:00:00Z"),
            ts("2026-01-01T00:00:00Z"),
        )
        .await;
        insert_serialized(
            &pool,
            &format!("00000000-0000-4000-8000-00000000000{index}"),
            "bad_probe",
            version_id,
            None,
            Some(blob.clone()),
            &format!("{:032x}", index + 1),
            ts("2026-01-03T00:00:00Z"),
            ts("2026-01-04T00:00:00Z"),
        )
        .await;
    }
    assert_eq!(
        airflow_db::decompress_serialized_dags(&pool)
            .await
            .expect("sweep"),
        1
    );
    let states: Vec<(String, Option<Value>, bool)> = sqlx::query(
        "select dag_version_id::text as version, data->'dag' as dag, \
                data_compressed is not null as compressed \
           from serialized_dag order by dag_version_id",
    )
    .fetch_all(&pool)
    .await
    .expect("rows")
    .iter()
    .map(|row| {
        (
            row.try_get("version").expect("version"),
            row.try_get("dag").ok().flatten(),
            row.try_get("compressed").expect("compressed"),
        )
    })
    .collect();
    assert_eq!(states[0].0, "00000000-0000-4000-8000-000000000201");
    assert_eq!(states[0].1, Some(valid["dag"].clone()));
    assert!(!states[0].2);
    assert_eq!(states[1].0, "00000000-0000-4000-8000-000000000202");
    assert_eq!(states[1].1, None);
    assert!(states[1].2);
    assert_eq!(states[2].0, "00000000-0000-4000-8000-000000000203");
    assert_eq!(states[2].1, None);
    assert!(states[2].2);
    assert_eq!(
        airflow_db::decompress_serialized_dags(&pool)
            .await
            .expect("idempotent"),
        0
    );
    println!("compressed sweep: corrupt and NUL rows left compressed");
}

#[tokio::test]
#[ignore = "needs a migrated scratch database in DAGSERIALIZED_DSN"]
async fn write_dag_rewrites_compressed_rows_in_place() {
    let pool = connect().await;
    reset(&pool).await;
    insert_dag(&pool, "write_probe").await;
    let created = ts("2026-01-01T00:00:00Z");
    let updated = ts("2026-01-02T00:00:00Z");
    let doc = json!({"__version": 3, "dag": {"dag_id": "write_probe", "tasks": []}});
    let hash = airflow_daghash::hash(&doc);
    let serialized_id = "00000000-0000-4000-8000-000000000010";
    let version_id = "00000000-0000-4000-8000-000000000301";
    insert_version(
        &pool,
        version_id,
        "write_probe",
        1,
        Some("v1"),
        created,
        updated,
    )
    .await;
    insert_serialized(
        &pool,
        serialized_id,
        "write_probe",
        version_id,
        None,
        Some(compress(&doc)),
        &hash,
        created,
        updated,
    )
    .await;
    sqlx::query(
        r#"
        insert into deadline_alert (id, created_at, serialized_dag_id, name, reference, interval,
                                    callback_def)
        values ('00000000-0000-4000-8000-0000000000aa'::uuid, now(), $1::uuid, 'probe',
                '{"reference_type":"DagRunQueuedAtDeadline"}'::jsonb,
                '{"__data__":30.0}'::jsonb, '{"path":"cb"}'::jsonb)
        "#,
    )
    .bind(serialized_id)
    .execute(&pool)
    .await
    .expect("deadline alert");
    let deadline_rows: i64 = sqlx::query_scalar("select count(*) from deadline_alert")
        .fetch_one(&pool)
        .await
        .expect("alerts");
    assert_eq!(deadline_rows, 1);

    let outcome = write_dag_pool(
        &pool,
        &DagWrite {
            dag_id: "write_probe",
            bundle_name: "dags-folder",
            bundle_version: Some("v1"),
            version_data: None,
            data: &doc,
            fileloc: "/opt/airflow/dags/write_probe.py",
            source_code: "# write_probe\n",
            language: "python",
            min_update_interval: Some(3600.0),
        },
    )
    .await
    .expect("rewrite");
    assert_eq!(outcome, Outcome::Updated);
    let row = sqlx::query(
        "select id::text, data, data_compressed, dag_hash, created_at, last_updated \
           from serialized_dag where id = $1::uuid",
    )
    .bind(serialized_id)
    .fetch_one(&pool)
    .await
    .expect("row");
    assert_eq!(row.get::<String, _>("id"), serialized_id);
    assert_eq!(row.get::<Option<Value>, _>("data"), Some(doc.clone()));
    assert_eq!(row.get::<Option<Vec<u8>>, _>("data_compressed"), None);
    assert_eq!(row.get::<String, _>("dag_hash"), hash);
    assert_eq!(row.get::<DateTime<Utc>, _>("created_at"), created);
    assert_eq!(row.get::<DateTime<Utc>, _>("last_updated"), updated);
    let (count, version_bundle, version_updated): (i64, Option<String>, DateTime<Utc>) =
        sqlx::query_as(
            "select count(*), (array_agg(bundle_version))[1], (array_agg(last_updated))[1] \
               from dag_version where dag_id = $1",
        )
        .bind("write_probe")
        .fetch_one(&pool)
        .await
        .expect("version");
    assert_eq!(
        (count, version_bundle.as_deref(), version_updated),
        (1, Some("v1"), updated)
    );
    assert_eq!(
        sqlx::query_scalar::<_, i64>("select count(*) from deadline_alert")
            .fetch_one(&pool)
            .await
            .expect("alerts"),
        1
    );

    // Hash equal, bundle version moved: keep one version, rewrite the compressed row too.
    sqlx::query(
        "update serialized_dag set data = 'null'::jsonb, data_compressed = $2, \
                created_at = $3, last_updated = $4 where id = $1::uuid",
    )
    .bind(serialized_id)
    .bind(compress(&doc))
    .bind(created)
    .bind(updated)
    .execute(&pool)
    .await
    .expect("recompress");
    let outcome = write_dag_pool(
        &pool,
        &DagWrite {
            dag_id: "write_probe",
            bundle_name: "dags-folder",
            bundle_version: Some("v2"),
            version_data: None,
            data: &doc,
            fileloc: "/opt/airflow/dags/write_probe.py",
            source_code: "# write_probe\n",
            language: "python",
            min_update_interval: Some(3600.0),
        },
    )
    .await
    .expect("bundle move");
    assert_eq!(outcome, Outcome::Updated);
    let row = sqlx::query(
        "select data, data_compressed, dag_hash, created_at, last_updated \
           from serialized_dag where id = $1::uuid",
    )
    .bind(serialized_id)
    .fetch_one(&pool)
    .await
    .expect("row");
    assert_eq!(row.get::<Option<Value>, _>("data"), Some(doc));
    assert_eq!(row.get::<Option<Vec<u8>>, _>("data_compressed"), None);
    assert_eq!(row.get::<String, _>("dag_hash"), hash);
    assert_eq!(row.get::<DateTime<Utc>, _>("created_at"), created);
    assert_eq!(row.get::<DateTime<Utc>, _>("last_updated"), updated);
    let (count, version_bundle): (i64, Option<String>) = sqlx::query_as(
        "select count(*), (array_agg(bundle_version))[1] from dag_version where dag_id = $1",
    )
    .bind("write_probe")
    .fetch_one(&pool)
    .await
    .expect("version");
    assert_eq!((count, version_bundle.as_deref()), (1, Some("v2")));
    assert_eq!(
        sqlx::query_scalar::<_, i64>("select count(*) from deadline_alert")
            .fetch_one(&pool)
            .await
            .expect("alerts"),
        1
    );
    println!("write_dag: compressed rows rewritten in place, same and moved bundle");
}

#[tokio::test]
#[ignore = "needs a migrated scratch database in DAGSERIALIZED_DSN"]
async fn write_dag_reuses_compressed_deadline_uuids_without_a_new_version() {
    let pool = connect().await;
    reset(&pool).await;
    insert_dag(&pool, "deadline_probe").await;
    let created = ts("2026-01-01T00:00:00Z");
    let updated = ts("2026-01-02T00:00:00Z");
    let alert_id = "00000000-0000-4000-8000-0000000000bb";
    let stored = json!({
        "__version": 3,
        "dag": {"dag_id": "deadline_probe", "deadline": [alert_id], "tasks": []}
    });
    let incoming = json!({
        "__version": 3,
        "dag": {
            "dag_id": "deadline_probe",
            "deadline": [{
                "name": "alert",
                "reference": {"reference_type": "DagRunQueuedAtDeadline"},
                "interval": {"__data__": 30.0},
                "callback": {"path": "cb"}
            }],
            "tasks": []
        }
    });
    let hash = airflow_daghash::hash(&stored);
    let serialized_id = "00000000-0000-4000-8000-000000000011";
    let version_id = "00000000-0000-4000-8000-000000000401";
    insert_version(
        &pool,
        version_id,
        "deadline_probe",
        1,
        None,
        created,
        updated,
    )
    .await;
    insert_serialized(
        &pool,
        serialized_id,
        "deadline_probe",
        version_id,
        None,
        Some(compress(&stored)),
        &hash,
        created,
        updated,
    )
    .await;
    sqlx::query(
        r#"
        insert into deadline_alert (id, created_at, serialized_dag_id, name, reference, interval,
                                    callback_def)
        values ($1::uuid, now(), $2::uuid, 'alert',
                '{"reference_type":"DagRunQueuedAtDeadline"}'::jsonb,
                '{"__data__":30.0}'::jsonb, '{"path":"cb"}'::jsonb)
        "#,
    )
    .bind(alert_id)
    .bind(serialized_id)
    .execute(&pool)
    .await
    .expect("deadline alert");
    let outcome = write_dag_pool(
        &pool,
        &DagWrite {
            dag_id: "deadline_probe",
            bundle_name: "dags-folder",
            bundle_version: None,
            version_data: None,
            data: &incoming,
            fileloc: "/opt/airflow/dags/deadline_probe.py",
            source_code: "# deadline_probe\n",
            language: "python",
            min_update_interval: Some(3600.0),
        },
    )
    .await
    .expect("write");
    assert_eq!(outcome, Outcome::Updated);
    let row = sqlx::query(
        "select data, data_compressed, dag_hash, created_at, last_updated \
           from serialized_dag where id = $1::uuid",
    )
    .bind(serialized_id)
    .fetch_one(&pool)
    .await
    .expect("row");
    assert_eq!(row.get::<Option<Value>, _>("data"), Some(stored));
    assert_eq!(row.get::<Option<Vec<u8>>, _>("data_compressed"), None);
    assert_eq!(row.get::<String, _>("dag_hash"), hash);
    assert_eq!(row.get::<DateTime<Utc>, _>("created_at"), created);
    assert_eq!(row.get::<DateTime<Utc>, _>("last_updated"), updated);
    let (versions, alerts): (i64, i64) = sqlx::query_as(
        "select (select count(*) from dag_version where dag_id = 'deadline_probe'), \
                (select count(*) from deadline_alert)",
    )
    .fetch_one(&pool)
    .await
    .expect("counts");
    assert_eq!((versions, alerts), (1, 1));
    println!("write_dag: compressed deadline row reused its alert UUIDs in place");
}
