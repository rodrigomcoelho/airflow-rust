//! A corrupt compressed `serialized_dag` row must not fail the scheduler loop or damage runs.
//! Needs a migrated scratch database in `AIRFLOW__DATABASE__SQL_ALCHEMY_CONN`.

use airflow_scheduler::{Scheduler, SchedulerConfig};
use sqlx::PgPool;

#[tokio::test]
#[ignore = "needs a migrated scratch database in AIRFLOW__DATABASE__SQL_ALCHEMY_CONN"]
async fn scheduler_skips_unreadable_serialized_dag() {
    let dsn = airflow_db::database_url();
    let pool = PgPool::connect(&dsn).await.expect("connect");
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
        r#"
        insert into dag (dag_id, is_paused, is_draining, is_stale, exceeds_max_non_backfill,
                         bundle_name, fileloc, timetable_type, partition_mapper_info,
                         max_active_tasks, max_active_runs, max_consecutive_failed_dag_runs,
                         has_task_concurrency_limits, has_import_errors, fail_fast,
                         timetable_asset_gated, next_dagrun, next_dagrun_data_interval_start,
                         next_dagrun_data_interval_end, next_dagrun_create_after)
        values ('sched_bad', false, false, false, false, 'dags-folder',
                '/opt/airflow/dags/sched_bad.py', 'airflow.timetables.simple.NullTimetable',
                '[]', 16, 16, 0, false, false, false, false, now() - interval '1 hour',
                now() - interval '2 hours', now() - interval '1 hour', now() - interval '1 hour')
        "#,
    )
    .execute(&pool)
    .await
    .expect("dag");
    sqlx::query(
        r#"
        insert into dag_version (id, version_number, dag_id, bundle_name, bundle_version,
                                 version_data, created_at, last_updated)
        values ('00000000-0000-4000-8000-000000000011'::uuid, 1, 'sched_bad', 'dags-folder',
                null, null, now(), now())
        "#,
    )
    .execute(&pool)
    .await
    .expect("version");
    sqlx::query(
        r#"
        insert into serialized_dag (id, dag_id, data, data_compressed, created_at, last_updated,
                                    dag_hash, dag_version_id)
        values ('00000000-0000-4000-8000-000000000012'::uuid, 'sched_bad', 'null'::jsonb,
                'not zlib'::bytea, now(), now(), '0123456789abcdef0123456789abcdef',
                '00000000-0000-4000-8000-000000000011'::uuid)
        "#,
    )
    .execute(&pool)
    .await
    .expect("serialized");
    sqlx::query(
        r#"
        insert into dag_run (id, dag_id, run_id, run_type, run_after, state, logical_date,
                             created_dag_version_id)
        values (nextval('dag_run_id_seq'), 'sched_bad', 'existing', 'manual', now(), 'running',
                now(), '00000000-0000-4000-8000-000000000011'::uuid)
        "#,
    )
    .execute(&pool)
    .await
    .expect("run");
    sqlx::query(
        r#"
        insert into task_instance (id, task_id, dag_id, run_id, try_number, pool, pool_slots,
                                   state, working_set, dag_version_id)
        values ('00000000-0000-4000-8000-000000000013'::uuid, 'a', 'sched_bad', 'existing', 1,
                'default_pool', 1, 'success', true,
                '00000000-0000-4000-8000-000000000011'::uuid)
        "#,
    )
    .execute(&pool)
    .await
    .expect("ti");
    drop(pool);

    let mut config = SchedulerConfig::from_config();
    config.redis_url = String::new();
    let scheduler = Scheduler::start(config).await.expect("scheduler start");
    scheduler.run_once().await.expect("scheduler loop");
    let _ = scheduler.complete().await;

    let pool = PgPool::connect(&dsn).await.expect("connect");
    let runs: i64 = sqlx::query_scalar("select count(*) from dag_run where dag_id = 'sched_bad'")
        .fetch_one(&pool)
        .await
        .expect("runs");
    assert_eq!(
        runs, 1,
        "the due corrupt Dag must not create a scheduled run"
    );
    let state: Option<String> = sqlx::query_scalar(
        "select state from task_instance where id = '00000000-0000-4000-8000-000000000013'::uuid",
    )
    .fetch_one(&pool)
    .await
    .expect("ti");
    assert_eq!(state.as_deref(), Some("success"));
    println!("scheduler: corrupt compressed Dag skipped without a new run or TI changes");
}
