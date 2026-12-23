//! Shared fixtures for the scheduler's PostgreSQL tests: each test binary gets its own
#![allow(dead_code)]

use airflow_scheduler::SchedulerConfig;
use chrono::{DateTime, Utc};
use serde_json::{Value, json};
use sqlx::{PgPool, Row};

pub fn asset(name: &str, uri: &str) -> Value {
    json!({"__type": "asset", "name": name, "uri": uri, "group": "asset", "extra": {}})
}

pub fn document(dag_id: &str, timetable: Value, catchup: bool) -> Value {
    json!({"__version__": 3, "dag": {
        "dag_id": dag_id,
        "tasks": [{"__type": "operator", "__var": {
            "task_id": "only",
            "task_type": "BashOperator",
            "downstream_task_ids": [],
            "trigger_rule": "all_success",
            "retry_delay": 300.0,
            "pool": "default_pool",
            "pool_slots": 1,
            "priority_weight": 1,
            "queue": "default",
            "max_tries": 0
        }}],
        "timetable": timetable,
        "catchup": catchup,
        "start_date": 0.0,
        "timezone": "UTC"
    }})
}

pub fn asset_triggered(condition: Value, batch: bool) -> Value {
    json!({"__type": "airflow.timetables.simple.AssetTriggeredTimetable",
           "__var": {"asset_condition": condition, "batch_asset_events": batch}})
}

pub fn asset_and_time(condition: Value) -> Value {
    json!({"__type": "airflow.timetables.assets.AssetAndTimeSchedule",
           "__var": {"asset_condition": condition,
                     "timetable": {"__type": "airflow.timetables.trigger.CronTriggerTimetable",
                                   "__var": {"expression": "@daily", "timezone": "UTC",
                                             "interval": 0.0, "run_immediately": false}}}})
}

pub async fn add_dag(
    pool: &PgPool,
    dag_id: &str,
    document: &Value,
    max_active_runs: i32,
    asset_expression: Option<&Value>,
    gated: bool,
    next_dagrun: Option<DateTime<Utc>>,
) {
    let version = uuid::Uuid::new_v4().to_string();
    sqlx::query(
        "insert into dag_bundle (name, active, template_params) values ('dags-folder', true, '{}') on conflict do nothing",
    )
    .execute(pool)
    .await
    .expect("bundle");
    sqlx::query(
        r#"
        insert into dag (dag_id, is_paused, is_draining, is_stale, exceeds_max_non_backfill,
                         bundle_name, fileloc, timetable_type, partition_mapper_info,
                         max_active_tasks, max_active_runs, max_consecutive_failed_dag_runs,
                         has_task_concurrency_limits, has_import_errors, fail_fast,
                         timetable_asset_gated, asset_expression,
                         next_dagrun, next_dagrun_data_interval_start,
                         next_dagrun_data_interval_end, next_dagrun_create_after)
        values ($1, false, false, false, false, 'dags-folder', $2, 'Timetable', '[]',
                16, $3, 0, false, false, false, $4, $5,
                $6, $6, $6, $6)
        "#,
    )
    .bind(dag_id)
    .bind(format!("/opt/airflow/dags/{dag_id}.py"))
    .bind(max_active_runs)
    .bind(gated)
    .bind(asset_expression)
    .bind(next_dagrun)
    .execute(pool)
    .await
    .expect("dag");
    sqlx::query(
        r#"
        insert into dag_version (id, version_number, dag_id, bundle_name, bundle_version,
                                 version_data, created_at, last_updated)
        values ($1::uuid, 1, $2, 'dags-folder', null, null, now(), now())
        "#,
    )
    .bind(&version)
    .bind(dag_id)
    .execute(pool)
    .await
    .expect("version");
    sqlx::query(
        r#"
        insert into serialized_dag (id, dag_id, data, data_compressed, created_at, last_updated,
                                    dag_hash, dag_version_id)
        values ($1::uuid, $2, $3, null, now(), now(), $4, $1::uuid)
        "#,
    )
    .bind(&version)
    .bind(dag_id)
    .bind(document)
    .bind(
        format!("{:0<32}", dag_id)
            .chars()
            .take(32)
            .collect::<String>(),
    )
    .execute(pool)
    .await
    .expect("serialized");
}

pub async fn add_asset(pool: &PgPool, name: &str, uri: &str) -> i32 {
    sqlx::query_scalar(
        r#"
        insert into asset (name, uri, "group", extra, created_at, updated_at)
        values ($1, $2, 'asset', '{}', now(), now()) returning id
        "#,
    )
    .bind(name)
    .bind(uri)
    .fetch_one(pool)
    .await
    .expect("asset")
}

pub async fn add_event(pool: &PgPool, asset_id: i32) -> i32 {
    sqlx::query_scalar(
        r#"insert into asset_event (asset_id, extra, "timestamp") values ($1, '{}', now()) returning id"#,
    )
    .bind(asset_id)
    .fetch_one(pool)
    .await
    .expect("event")
}

pub async fn queue(pool: &PgPool, dag_id: &str, asset_id: i32, event_id: i32) {
    sqlx::query(
        r#"insert into asset_dag_run_queue (target_dag_id, asset_event_id, asset_id, created_at)
           values ($1, $2, $3, now())"#,
    )
    .bind(dag_id)
    .bind(event_id)
    .bind(asset_id)
    .execute(pool)
    .await
    .expect("queue");
}

pub fn config() -> SchedulerConfig {
    SchedulerConfig {
        redis_url: String::new(),
        heartbeat_secs: 1.0,
        idle_sleep_secs: 0.1,
        parallel_slots: 0,
        max_dagruns_per_loop: 10,
        max_dagruns_per_loop_to_schedule: 20,
        max_tis_per_query: 1,
        orphaned_check_interval_secs: 300.0,
        task_queued_timeout_secs: 600.0,
        stuck_retries: 2,
        num_runs: 1,
        only_idle: false,
        max_consecutive_failed_dag_runs: 0,
    }
}

pub async fn runs(pool: &PgPool, dag_id: &str) -> Vec<String> {
    sqlx::query("select run_type from dag_run where dag_id = $1 order by id")
        .bind(dag_id)
        .fetch_all(pool)
        .await
        .expect("runs")
        .iter()
        .map(|row| row.get::<String, _>(0))
        .collect()
}

pub async fn exceeds(pool: &PgPool, dag_id: &str) -> bool {
    sqlx::query_scalar("select exceeds_max_non_backfill from dag where dag_id = $1")
        .bind(dag_id)
        .fetch_one(pool)
        .await
        .expect("exceeds")
}

pub async fn queued(pool: &PgPool, dag_id: &str) -> i64 {
    sqlx::query_scalar("select count(*) from asset_dag_run_queue where target_dag_id = $1")
        .bind(dag_id)
        .fetch_one(pool)
        .await
        .expect("queue count")
}

pub fn identity_mapper() -> Value {
    json!({"__type": "airflow.partition_mappers.identity.IdentityMapper", "__var": {}})
}

pub fn partitioned_timetable_with(condition: Value, mappers: Value, default: Value) -> Value {
    json!({"__type": "airflow.timetables.simple.PartitionedAssetTimetable",
           "__var": {"asset_condition": condition,
                     "partition_mapper_config": mappers,
                     "default_partition_mapper": default,
                     "batch_asset_events": true}})
}

pub fn partitioned_timetable(condition: Value) -> Value {
    partitioned_timetable_with(condition, json!([]), identity_mapper())
}

/// `compute_rollup_fingerprint` of a serialized timetable.
pub fn partition_fingerprint(timetable: &Value) -> Value {
    airflow_assets::events::rollup_fingerprint(
        timetable["__var"].as_object().expect("timetable var"),
    )
}

pub async fn add_apdr(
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

pub async fn add_key_log(
    pool: &PgPool,
    apdr_id: i32,
    asset_id: i32,
    event_id: i32,
    source_key: &str,
    target_key: &str,
    dag_id: &str,
) {
    sqlx::query(
        r#"
        insert into partitioned_asset_key_log
            (asset_id, asset_event_id, asset_partition_dag_run_id, source_partition_key,
             target_dag_id, target_partition_key, created_at)
        values ($1, $2, $3, $4, $5, $6, now())
        "#,
    )
    .bind(asset_id)
    .bind(event_id)
    .bind(apdr_id)
    .bind(source_key)
    .bind(target_key)
    .bind(dag_id)
    .execute(pool)
    .await
    .expect("key log");
}
