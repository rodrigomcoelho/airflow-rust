mod common;

use airflow_scheduler::Scheduler;
use chrono::{DateTime, Utc};
use serde_json::{Value, json};
use sqlx::PgPool;

use common::*;

fn partitioned_timetable(condition: Value) -> Value {
    json!({"__type": "airflow.timetables.simple.PartitionedAssetTimetable",
           "__var": {"asset_condition": condition,
                     "partition_mapper_config": [],
                     "default_partition_mapper": {
                         "__type": "airflow.partition_mappers.identity.IdentityMapper",
                         "__var": {}},
                     "batch_asset_events": true}})
}

async fn add_apdr(
    pool: &PgPool,
    dag_id: &str,
    partition_key: &str,
    partition_date: Option<DateTime<Utc>>,
    fingerprint: Option<&Value>,
) -> i32 {
    sqlx::query_scalar(
        r#"
        insert into asset_partition_dag_run
            (target_dag_id, created_dag_run_id, partition_key, pending_partition_key,
             partition_date, rollup_fingerprint, created_at, updated_at)
        values ($1, null, $2, null, $3, $4, now(), now()) returning id
        "#,
    )
    .bind(dag_id)
    .bind(partition_key)
    .bind(partition_date)
    .bind(fingerprint)
    .fetch_one(pool)
    .await
    .expect("apdr")
}

async fn add_key_log(
    pool: &PgPool,
    apdr_id: i32,
    asset_id: i32,
    event_id: i32,
    key: &str,
    dag_id: &str,
) {
    sqlx::query(
        r#"
        insert into partitioned_asset_key_log
            (asset_id, asset_event_id, asset_partition_dag_run_id, source_partition_key,
             target_dag_id, target_partition_key, created_at)
        values ($1, $2, $3, $4, $5, $4, now())
        "#,
    )
    .bind(asset_id)
    .bind(event_id)
    .bind(apdr_id)
    .bind(key)
    .bind(dag_id)
    .execute(pool)
    .await
    .expect("key log");
}

#[tokio::test]
#[ignore = "needs a PostgreSQL server in AIRFLOW_SCHEDULER_DSN"]
async fn partitioned_apdrs_fire_once_and_clear_stale_rows() {
    let server = std::env::var("AIRFLOW_SCHEDULER_DSN").expect("AIRFLOW_SCHEDULER_DSN");
    let scratch = airflow_db::scratch::ScratchDatabase::migrated(&server).await;
    unsafe {
        std::env::set_var("AIRFLOW__DATABASE__SQL_ALCHEMY_CONN", scratch.dsn());
    }
    let pool = scratch.pool().clone();
    sqlx::query(
        "insert into log_template (id, filename, elasticsearch_id, created_at) values (1, 'x', 'x', now())",
    )
    .execute(&pool)
    .await
    .expect("log template");
    let source = add_asset(&pool, "source", "s3://source").await;
    sqlx::query("insert into asset_active (name, uri) select name, uri from asset")
        .execute(&pool)
        .await
        .expect("active");

    let condition = json!({"__type": "asset_all", "objects": [asset("source", "s3://source")]});
    let timetable = partitioned_timetable(condition.clone());
    add_dag(
        &pool,
        "partitioned",
        &document("partitioned", timetable.clone(), false),
        16,
        Some(&condition),
        false,
        None,
    )
    .await;
    sqlx::query("update dag set timetable_partitioned = true where dag_id = 'partitioned'")
        .execute(&pool)
        .await
        .expect("partitioned");
    // The Dag declares the asset, so the orphanage keeps it active.
    sqlx::query(
        "insert into dag_schedule_asset_reference (asset_id, dag_id, created_at, updated_at) \
         values ($1, 'partitioned', now(), now())",
    )
    .bind(source)
    .execute(&pool)
    .await
    .expect("reference");
    let fingerprint = airflow_assets::events::rollup_fingerprint(
        timetable["__var"].as_object().expect("timetable var"),
    );

    let carried = Utc::now() - chrono::Duration::days(2);
    let event = add_event(&pool, source).await;
    let first = add_apdr(
        &pool,
        "partitioned",
        "2024-01-01",
        Some(carried),
        Some(&fingerprint),
    )
    .await;
    add_key_log(&pool, first, source, event, "2024-01-01", "partitioned").await;
    // A legacy row without a fingerprint is stale: it and its key log are dropped.
    let stale = add_apdr(&pool, "partitioned", "2024-01-02", None, None).await;
    add_key_log(&pool, stale, source, event, "2024-01-02", "partitioned").await;

    let scheduler = Scheduler::start(config()).await.expect("scheduler");
    scheduler.run_once().await.expect("pass 1");
    let run: (String, String, Option<String>, Option<DateTime<Utc>>) = sqlx::query_as(
        "select run_type, run_id, partition_key, partition_date from dag_run where dag_id = 'partitioned'",
    )
    .fetch_one(&pool)
    .await
    .expect("run");
    assert_eq!(run.0, "asset_triggered");
    assert_eq!(run.2.as_deref(), Some("2024-01-01"));
    // The identity mapper has no temporal anchor: the date carried on the APDR is used.
    assert_eq!(run.3, Some(carried));
    let created: Option<i32> =
        sqlx::query_scalar("select created_dag_run_id from asset_partition_dag_run where id = $1")
            .bind(first)
            .fetch_one(&pool)
            .await
            .expect("created");
    assert!(created.is_some());
    let consumed: i64 =
        sqlx::query_scalar("select count(*) from dagrun_asset_event where event_id = $1")
            .bind(event)
            .fetch_one(&pool)
            .await
            .expect("consumed");
    assert_eq!(consumed, 1);
    let stale_rows: i64 =
        sqlx::query_scalar("select count(*) from asset_partition_dag_run where id = $1")
            .bind(stale)
            .fetch_one(&pool)
            .await
            .expect("stale rows");
    assert_eq!(stale_rows, 0);
    let stale_logs: i64 = sqlx::query_scalar(
        "select count(*) from partitioned_asset_key_log where asset_partition_dag_run_id = $1",
    )
    .bind(stale)
    .fetch_one(&pool)
    .await
    .expect("stale logs");
    assert_eq!(stale_logs, 0);

    // The APDR is done: a second pass creates nothing.
    scheduler.run_once().await.expect("pass 2");
    assert_eq!(runs(&pool, "partitioned").await.len(), 1);

    // Two schedulers on one pending APDR: the row lock lets exactly one create the run.
    let event2 = add_event(&pool, source).await;
    let second_apdr = add_apdr(&pool, "partitioned", "2024-01-03", None, Some(&fingerprint)).await;
    add_key_log(
        &pool,
        second_apdr,
        source,
        event2,
        "2024-01-03",
        "partitioned",
    )
    .await;
    let second = Scheduler::start(config()).await.expect("second scheduler");
    let (first_pass, second_pass) = tokio::join!(scheduler.run_once(), second.run_once());
    first_pass.expect("first scheduler");
    second_pass.expect("second scheduler");
    assert_eq!(runs(&pool, "partitioned").await.len(), 2);
    let consumed2: i64 =
        sqlx::query_scalar("select count(*) from dagrun_asset_event where event_id = $1")
            .bind(event2)
            .fetch_one(&pool)
            .await
            .expect("consumed2");
    assert_eq!(consumed2, 1);
    second.complete().await.expect("second complete");
    scheduler.complete().await.expect("complete");
}
