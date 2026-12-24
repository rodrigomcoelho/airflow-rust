//! A corrupt or wrongly shaped `serialized_dag` row must not fail the scheduler loop or damage
//! runs. Needs a PostgreSQL server in `AIRFLOW_SCHEDULER_DSN`; the test creates and drops its own
//! scratch database, so the configured installation is never touched.

use airflow_db::scratch::ScratchDatabase;
use airflow_scheduler::{Scheduler, SchedulerConfig};
use serde_json::{Value, json};
use sqlx::PgPool;

const VERSION_BAD: &str = "00000000-0000-4000-8000-000000000011";
const SERIALIZED_BAD: &str = "00000000-0000-4000-8000-000000000012";
const VERSION_SHAPE: &str = "00000000-0000-4000-8000-000000000021";
const SERIALIZED_SHAPE: &str = "00000000-0000-4000-8000-000000000022";
const VERSION_OK: &str = "00000000-0000-4000-8000-000000000031";
const SERIALIZED_OK: &str = "00000000-0000-4000-8000-000000000032";

/// A due Dag row: the next pass picks it up for scheduled-run creation.
async fn insert_dag(pool: &PgPool, dag_id: &str) {
    sqlx::query(
        r#"
        insert into dag (dag_id, is_paused, is_draining, is_stale, exceeds_max_non_backfill,
                         bundle_name, fileloc, timetable_type, partition_mapper_info,
                         max_active_tasks, max_active_runs, max_consecutive_failed_dag_runs,
                         has_task_concurrency_limits, has_import_errors, fail_fast,
                         timetable_asset_gated, next_dagrun, next_dagrun_data_interval_start,
                         next_dagrun_data_interval_end, next_dagrun_create_after)
        values ($1, false, false, false, false, 'dags-folder',
                '/opt/airflow/dags/' || $1 || '.py', 'airflow.timetables.simple.NullTimetable',
                '[]', 16, 16, 0, false, false, false, false, now() - interval '1 hour',
                now() - interval '2 hours', now() - interval '1 hour', now() - interval '1 hour')
        "#,
    )
    .bind(dag_id)
    .execute(pool)
    .await
    .expect("dag");
}

async fn insert_version(pool: &PgPool, dag_id: &str, version: &str) {
    sqlx::query(
        r#"
        insert into dag_version (id, version_number, dag_id, bundle_name, bundle_version,
                                 version_data, created_at, last_updated)
        values ($1::uuid, 1, $2, 'dags-folder', null, null, now(), now())
        "#,
    )
    .bind(version)
    .bind(dag_id)
    .execute(pool)
    .await
    .expect("version");
}

async fn insert_serialized(
    pool: &PgPool,
    dag_id: &str,
    serialized_id: &str,
    version: &str,
    data: Value,
    compressed: Option<&[u8]>,
) {
    sqlx::query(
        r#"
        insert into serialized_dag (id, dag_id, data, data_compressed, created_at, last_updated,
                                    dag_hash, dag_version_id)
        values ($1::uuid, $2, $3, $4, now(), now(),
                '0123456789abcdef0123456789abcdef', $5::uuid)
        "#,
    )
    .bind(serialized_id)
    .bind(dag_id)
    .bind(sqlx::types::Json(data))
    .bind(compressed)
    .bind(version)
    .execute(pool)
    .await
    .expect("serialized");
}

/// A running run with one finished TI: the scheduler examines it every pass.
async fn insert_run_with_ti(pool: &PgPool, dag_id: &str, version: &str, ti_id: &str) {
    sqlx::query(
        r#"
        insert into dag_run (id, dag_id, run_id, run_type, run_after, state, logical_date,
                             created_dag_version_id)
        values (nextval('dag_run_id_seq'), $1, 'existing', 'manual', now(), 'running', now(),
                $2::uuid)
        "#,
    )
    .bind(dag_id)
    .bind(version)
    .execute(pool)
    .await
    .expect("run");
    sqlx::query(
        r#"
        insert into task_instance (id, task_id, dag_id, run_id, try_number, pool, pool_slots,
                                   state, working_set, dag_version_id)
        values ($1::uuid, 'a', $2, 'existing', 1, 'default_pool', 1, 'success', true, $3::uuid)
        "#,
    )
    .bind(ti_id)
    .bind(dag_id)
    .bind(version)
    .execute(pool)
    .await
    .expect("ti");
}

/// The serialized timetable shared by the readable and the wrong-shape documents.
fn daily_timetable() -> Value {
    json!({
        "__type": "airflow.timetables.interval.CronDataIntervalTimetable",
        "__var": {"expression": "0 0 * * *", "timezone": "UTC"},
    })
}

/// A document the scheduler can read: one inline `EmptyOperator` on a daily cron.
fn healthy_document() -> Value {
    json!({
        "dag": {
            "dag_id": "sched_ok",
            "catchup": false,
            "timetable": daily_timetable(),
            "tasks": [{
                "__type": "operator",
                "__var": {"task_id": "ok", "task_type": "EmptyOperator", "_is_empty": true},
            }],
        }
    })
}

#[tokio::test]
#[ignore = "needs a PostgreSQL server in AIRFLOW_SCHEDULER_DSN"]
async fn scheduler_skips_unreadable_serialized_dag() {
    let server = std::env::var("AIRFLOW_SCHEDULER_DSN")
        .expect("AIRFLOW_SCHEDULER_DSN (a PostgreSQL server, never the Airflow installation DSN)");
    let scratch = ScratchDatabase::migrated(&server).await;
    // The scheduler connects through `airflow_db::pool()`, which reads this setting.
    unsafe { std::env::set_var("AIRFLOW__DATABASE__SQL_ALCHEMY_CONN", scratch.dsn()) };
    let pool = scratch.pool().clone();
    sqlx::query("truncate dag cascade")
        .execute(&pool)
        .await
        .expect("truncate");
    sqlx::query(
        "insert into dag_bundle (name, active, template_params) values ('dags-folder', true, '{}') on conflict do nothing",
    )
    .execute(&pool)
    .await
    .expect("bundle");
    sqlx::query(
        "insert into log_template (id, filename, elasticsearch_id, created_at) \
         values (1, 'default', 'default', now()) on conflict (id) do nothing",
    )
    .execute(&pool)
    .await
    .expect("log template");

    // 1. The stored payload does not decode.
    insert_dag(&pool, "sched_bad").await;
    insert_version(&pool, "sched_bad", VERSION_BAD).await;
    insert_serialized(
        &pool,
        "sched_bad",
        SERIALIZED_BAD,
        VERSION_BAD,
        Value::Null,
        Some(b"not zlib"),
    )
    .await;
    insert_run_with_ti(
        &pool,
        "sched_bad",
        VERSION_BAD,
        "00000000-0000-4000-8000-000000000013",
    )
    .await;

    // 2. Valid JSON of the wrong shape: a Dag object without a task list is not an empty Dag.
    insert_dag(&pool, "sched_shape").await;
    insert_version(&pool, "sched_shape", VERSION_SHAPE).await;
    insert_serialized(
        &pool,
        "sched_shape",
        SERIALIZED_SHAPE,
        VERSION_SHAPE,
        json!({
            "dag": {"dag_id": "sched_shape", "catchup": false,
                    "timetable": daily_timetable(), "tasks": "not a list"}
        }),
        None,
    )
    .await;
    insert_run_with_ti(
        &pool,
        "sched_shape",
        VERSION_SHAPE,
        "00000000-0000-4000-8000-000000000023",
    )
    .await;

    // 3. A healthy Dag next to them: its run is created in the same pass.
    insert_dag(&pool, "sched_ok").await;
    insert_version(&pool, "sched_ok", VERSION_OK).await;
    insert_serialized(
        &pool,
        "sched_ok",
        SERIALIZED_OK,
        VERSION_OK,
        healthy_document(),
        None,
    )
    .await;

    let mut config = SchedulerConfig::from_config().unwrap();
    config.redis_url = String::new();
    let scheduler = Scheduler::start(config).await.expect("scheduler start");
    scheduler.run_once().await.expect("scheduler loop");
    let _ = scheduler.complete().await;

    // The undecodable Dag: no scheduled run, and its run/TI are untouched.
    let runs: i64 = sqlx::query_scalar("select count(*) from dag_run where dag_id = 'sched_bad'")
        .fetch_one(scratch.pool())
        .await
        .expect("runs");
    assert_eq!(
        runs, 1,
        "the due corrupt Dag must not create a scheduled run"
    );
    let state: Option<String> = sqlx::query_scalar(
        "select state from task_instance where id = '00000000-0000-4000-8000-000000000013'::uuid",
    )
    .fetch_one(scratch.pool())
    .await
    .expect("ti");
    assert_eq!(state.as_deref(), Some("success"));

    // The wrong-shape Dag: same, never read as an empty (finished) Dag.
    let runs: i64 = sqlx::query_scalar("select count(*) from dag_run where dag_id = 'sched_shape'")
        .fetch_one(scratch.pool())
        .await
        .expect("shape runs");
    assert_eq!(
        runs, 1,
        "the wrong-shape Dag must not create a scheduled run"
    );
    let run_state: String = sqlx::query_scalar(
        "select state from dag_run where dag_id = 'sched_shape' and run_id = 'existing'",
    )
    .fetch_one(scratch.pool())
    .await
    .expect("shape run");
    assert_eq!(run_state, "running", "its existing run must not be decided");
    let state: Option<String> = sqlx::query_scalar(
        "select state from task_instance where id = '00000000-0000-4000-8000-000000000023'::uuid",
    )
    .fetch_one(scratch.pool())
    .await
    .expect("shape ti");
    assert_eq!(state.as_deref(), Some("success"), "its TI must not change");

    // The healthy Dag still got its run in the same pass.
    let runs: i64 = sqlx::query_scalar("select count(*) from dag_run where dag_id = 'sched_ok'")
        .fetch_one(scratch.pool())
        .await
        .expect("ok runs");
    assert_eq!(runs, 1, "the healthy Dag is scheduled in the same pass");
    let state: Option<String> = sqlx::query_scalar(
        "select state from task_instance where dag_id = 'sched_ok' and task_id = 'ok'",
    )
    .fetch_one(scratch.pool())
    .await
    .expect("ok ti");
    assert_eq!(state.as_deref(), Some("success"), "the inline task ran");

    println!(
        "scheduler: unreadable Dags skipped without a new run or TI changes; the healthy Dag ran"
    );
}
