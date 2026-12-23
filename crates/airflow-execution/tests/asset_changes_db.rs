//! The asset registration of `PATCH /state` against a real schema.
//!
//! Ignored by default: needs a PostgreSQL server in `AIRFLOW_EXECUTION_DSN`. Each test creates
//! its own scratch database from `crates/airflow-db/assets/schema.sql` and drops it at the end,
//! so the configured database is never touched.

use std::time::{SystemTime, UNIX_EPOCH};

use airflow_execution::ExecutionError;
use airflow_execution::port::update_state;
use serde_json::{Value, json};
use sqlx::PgPool;

const TI: &str = "00000000-0000-4000-8000-0000000000aa";
const DAG: &str = "db_test_dag";
const RUN: &str = "db_test_run";
const HEAD_VERSION: &str = "2026-12-01";

struct ScratchDatabase {
    admin: PgPool,
    name: String,
    pool: PgPool,
}

impl ScratchDatabase {
    async fn new(dsn: &str) -> Self {
        let admin = PgPool::connect(dsn).await.expect("connect");
        let unique = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .expect("clock")
            .as_nanos();
        let name = format!("ex_{}_{unique}", std::process::id());
        sqlx::raw_sql(sqlx::AssertSqlSafe(format!("create database {name}")))
            .execute(&admin)
            .await
            .expect("create scratch database");
        let options: sqlx::postgres::PgConnectOptions = dsn.parse().expect("dsn");
        let pool = PgPool::connect_with(options.database(&name))
            .await
            .expect("connect scratch database");
        let schema = format!(
            "{}\nset search_path to public;\n",
            include_str!("../../airflow-db/assets/schema.sql")
        );
        sqlx::raw_sql(sqlx::AssertSqlSafe(schema))
            .execute(&pool)
            .await
            .expect("schema");
        Self { admin, name, pool }
    }

    async fn drop(self) {
        self.pool.close().await;
        sqlx::raw_sql(sqlx::AssertSqlSafe(format!(
            "drop database if exists {} with (force)",
            self.name
        )))
        .execute(&self.admin)
        .await
        .expect("drop scratch database");
    }
}

fn outlet() -> Value {
    json!({"name": "db_test_asset", "uri": "s3://db-test/asset", "type": "Asset"})
}

fn success_body(task_outlets: Value, outlet_events: Value) -> Value {
    json!({
        "state": "success",
        "end_date": "2026-11-19T12:00:00Z",
        "task_outlets": task_outlets,
        "outlet_events": outlet_events,
    })
}

/// A running TI whose Dag and run exist, plus one active asset with an outlet reference.
async fn seed(pool: &PgPool) {
    sqlx::raw_sql(sqlx::AssertSqlSafe(format!(
        r#"
        insert into dag_bundle (name) values ('dags-folder') on conflict do nothing;
        insert into dag (dag_id, is_paused, is_stale, bundle_name, fileloc, timetable_type,
                         partition_mapper_info, max_active_tasks, max_consecutive_failed_dag_runs,
                         has_task_concurrency_limits)
        values ('{DAG}', false, false, 'dags-folder', '/opt/airflow/dags/db_test.py',
                'airflow.timetables.simple.NullTimetable', '[]', 16, 0, false);
        insert into dag_run (id, dag_id, run_id, run_type, run_after, state, logical_date, conf)
        values (nextval('dag_run_id_seq'), '{DAG}', '{RUN}', 'manual', now(), 'running',
                now(), '{{}}'::jsonb);
        insert into task_instance (id, task_id, dag_id, run_id, try_number, max_tries, pool,
                                   pool_slots, state, working_set, hostname, pid)
        values ('{TI}'::uuid, 'bash', '{DAG}', '{RUN}', 1, 0, 'default_pool', 1, 'running',
                true, 'db-test', 42);
        insert into asset (name, uri, "group", extra, created_at, updated_at)
        values ('db_test_asset', 's3://db-test/asset', 'asset', '{{}}', now(), now());
        insert into asset_active (name, uri) values ('db_test_asset', 's3://db-test/asset');
        insert into task_outlet_asset_reference
          (asset_id, dag_id, task_id, allow_consumer_teams, allow_global_consumers,
           created_at, updated_at)
        select id, '{DAG}', 'bash', null, true, now(), now()
          from asset where name = 'db_test_asset';
        "#
    )))
    .execute(pool)
    .await
    .expect("seed");
}

/// A partition-mapped consumer without a serialized Dag, so the registration fails.
async fn add_broken_consumer(pool: &PgPool) {
    sqlx::raw_sql(
        r#"
        insert into dag (dag_id, is_paused, is_stale, bundle_name, fileloc, timetable_type,
                         timetable_partitioned, partition_mapper_info, max_active_tasks,
                         max_consecutive_failed_dag_runs, has_task_concurrency_limits)
        values ('db_test_partitioned', false, false, 'dags-folder',
                '/opt/airflow/dags/db_test.py', 'airflow.timetables.simple.NullTimetable',
                true, '[]', 16, 0, false);
        insert into dag_schedule_asset_reference
          (asset_id, dag_id, allow_producer_teams, allow_global_producers, created_at, updated_at)
        select id, 'db_test_partitioned', '[]', true, now(), now()
          from asset where name = 'db_test_asset';
        update dag_run set partition_key = '2026-01-02', partition_date = '2026-01-02'
         where dag_id = 'db_test_dag' and run_id = 'db_test_run';
        "#,
    )
    .execute(pool)
    .await
    .expect("broken consumer");
}

async fn scratch() -> ScratchDatabase {
    let dsn = std::env::var("AIRFLOW_EXECUTION_DSN").expect("AIRFLOW_EXECUTION_DSN");
    ScratchDatabase::new(&dsn).await
}

#[tokio::test]
#[ignore = "needs a PostgreSQL server in AIRFLOW_EXECUTION_DSN"]
async fn success_commits_one_asset_event() {
    let scratch = scratch().await;
    let pool = &scratch.pool;
    seed(pool).await;
    let body = success_body(json!([outlet()]), json!([]));
    let outcome = update_state(pool, TI, "execution", &body, HEAD_VERSION)
        .await
        .expect("update");
    assert!(!outcome.duplicate);
    let events: i64 = sqlx::query_scalar("select count(*) from asset_event")
        .fetch_one(pool)
        .await
        .expect("count");
    assert_eq!(events, 1);
    scratch.drop().await;
}

#[tokio::test]
#[ignore = "needs a PostgreSQL server in AIRFLOW_EXECUTION_DSN"]
async fn failed_registration_marks_the_task_failed() {
    let scratch = scratch().await;
    let pool = &scratch.pool;
    seed(pool).await;
    add_broken_consumer(pool).await;
    let body = success_body(json!([outlet()]), json!([]));
    update_state(pool, TI, "execution", &body, HEAD_VERSION)
        .await
        .expect("update");
    let state: Option<String> =
        sqlx::query_scalar("select state from task_instance where id = $1::uuid")
            .bind(TI)
            .fetch_one(pool)
            .await
            .expect("state");
    assert_eq!(state.as_deref(), Some("failed"));
    let events: i64 = sqlx::query_scalar("select count(*) from asset_event")
        .fetch_one(pool)
        .await
        .expect("count");
    assert_eq!(events, 0);
    let logged: i64 = sqlx::query_scalar(
        "select count(*) from log where task_instance_id = $1::uuid and event = 'failed'",
    )
    .bind(TI)
    .fetch_one(pool)
    .await
    .expect("log");
    assert_eq!(logged, 1);
    scratch.drop().await;
}

#[tokio::test]
#[ignore = "needs a PostgreSQL server in AIRFLOW_EXECUTION_DSN"]
async fn data_error_answers_422_and_rolls_back() {
    let scratch = scratch().await;
    let pool = &scratch.pool;
    seed(pool).await;
    // The alias name does not fit its column: the database rejects it (SQLSTATE 22).
    let long_name = "a".repeat(1600);
    let body = success_body(
        json!([{"name": long_name, "type": "AssetAlias"}]),
        json!([{"dest_asset_key": {"name": "db_test_asset", "uri": "s3://db-test/asset"},
                "extra": {}, "source_alias_name": long_name}]),
    );
    let error = update_state(pool, TI, "execution", &body, HEAD_VERSION)
        .await
        .err()
        .expect("422");
    assert!(matches!(error, ExecutionError::InvalidPayload(_)));
    assert_eq!(error.status(), 422);
    let state: Option<String> =
        sqlx::query_scalar("select state from task_instance where id = $1::uuid")
            .bind(TI)
            .fetch_one(pool)
            .await
            .expect("state");
    assert_eq!(state.as_deref(), Some("running"));
    let events: i64 = sqlx::query_scalar("select count(*) from asset_event")
        .fetch_one(pool)
        .await
        .expect("count");
    assert_eq!(events, 0);
    scratch.drop().await;
}
