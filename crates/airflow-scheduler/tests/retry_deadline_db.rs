//! The scheduler computes `retry_at` with Airflow 3.4.1's exponential-backoff rule
//! (the real scheduling pass, not a direct call to the formula).
//!
//! Expected deadlines are the values produced by the 3.4.1 reference
//! `_compute_retry_deadline` for the same inputs (see the constants below).

use airflow_scheduler::Scheduler;
use chrono::{DateTime, Utc};
use serde_json::json;

#[tokio::test]
#[ignore = "needs a PostgreSQL server in AIRFLOW_SCHEDULER_DSN"]
async fn run_once_computes_retry_deadlines_like_airflow_341() {
    let server = std::env::var("AIRFLOW_SCHEDULER_DSN").expect("AIRFLOW_SCHEDULER_DSN");
    let scratch = airflow_db::scratch::ScratchDatabase::migrated(&server).await;
    unsafe {
        std::env::set_var("AIRFLOW__DATABASE__SQL_ALCHEMY_CONN", scratch.dsn());
        std::env::set_var("AIRFLOW__CORE__EXECUTOR", "CeleryExecutor");
    }
    let pool = scratch.pool().clone();

    sqlx::query(
        "insert into log_template (id, filename, elasticsearch_id, created_at) values (1, 'x', 'x', now())",
    )
    .execute(&pool)
    .await
    .expect("log template");
    sqlx::query(
        "insert into dag_bundle (name, active, template_params) values ('dags-folder', true, '{}') on conflict do nothing",
    )
    .execute(&pool)
    .await
    .expect("bundle");

    let dag_id = "retry_dag";
    let version = "00000000-0000-0000-0000-0000000000a1";
    sqlx::query(
        r#"
        insert into dag (dag_id, is_paused, is_draining, is_stale, exceeds_max_non_backfill,
                         bundle_name, fileloc, timetable_type, partition_mapper_info,
                         max_active_tasks, max_active_runs, max_consecutive_failed_dag_runs,
                         has_task_concurrency_limits, has_import_errors, fail_fast,
                         timetable_asset_gated, asset_expression,
                         next_dagrun, next_dagrun_data_interval_start,
                         next_dagrun_data_interval_end, next_dagrun_create_after)
        values ($1, false, false, false, false, 'dags-folder', $2, 'NullTimetable', '[]',
                16, 16, 0, false, false, false, false, null,
                null, null, null, null)
        "#,
    )
    .bind(dag_id)
    .bind(format!("/opt/airflow/dags/{dag_id}.py"))
    .execute(&pool)
    .await
    .expect("dag");
    sqlx::query(
        r#"
        insert into dag_version (id, version_number, dag_id, bundle_name, bundle_version,
                                 version_data, created_at, last_updated)
        values ($1::uuid, 1, $2, 'dags-folder', null, null, now(), now())
        "#,
    )
    .bind(version)
    .bind(dag_id)
    .execute(&pool)
    .await
    .expect("version");

    let doc = json!({"__version__": 3, "dag": {
        "dag_id": dag_id,
        "catchup": false,
        "start_date": 0.0,
        "timezone": "UTC",
        "timetable": {"__type": "airflow.timetables.simple.NullTimetable", "__var": {}},
        "tasks": [
            {"__type": "operator", "__var": {
                "task_id": "backoff_task", "task_type": "BashOperator",
                "downstream_task_ids": [], "trigger_rule": "all_success",
                "retry_delay": 60.0, "retry_exponential_backoff": 2.0,
                "max_retries": 5, "pool": "default_pool", "pool_slots": 1,
                "priority_weight": 1, "queue": "default"
            }},
            {"__type": "operator", "__var": {
                "task_id": "mapped_backoff", "task_type": "BashOperator",
                "downstream_task_ids": [], "trigger_rule": "all_success",
                "retry_delay": 30.0, "retry_exponential_backoff": 2.0,
                "_is_mapped": true,
                "max_retries": 5, "pool": "default_pool", "pool_slots": 1,
                "priority_weight": 1, "queue": "default"
            }},
            {"__type": "operator", "__var": {
                "task_id": "capped_task", "task_type": "BashOperator",
                "downstream_task_ids": [], "trigger_rule": "all_success",
                "retry_delay": 60.0, "retry_exponential_backoff": 2.0,
                "max_retry_delay": 90.0,
                "max_retries": 5, "pool": "default_pool", "pool_slots": 1,
                "priority_weight": 1, "queue": "default"
            }},
            {"__type": "operator", "__var": {
                "task_id": "override_task", "task_type": "BashOperator",
                "downstream_task_ids": [], "trigger_rule": "all_success",
                "retry_delay": 300.0, "retry_exponential_backoff": 2.0,
                "max_retries": 5, "pool": "default_pool", "pool_slots": 1,
                "priority_weight": 1, "queue": "default"
            }},
            {"__type": "operator", "__var": {
                "task_id": "plain_task", "task_type": "BashOperator",
                "downstream_task_ids": [], "trigger_rule": "all_success",
                "retry_delay": 300.0,
                "max_retries": 5, "pool": "default_pool", "pool_slots": 1,
                "priority_weight": 1, "queue": "default"
            }}
        ]
    }});
    sqlx::query(
        r#"
        insert into serialized_dag (id, dag_id, data, data_compressed, created_at, last_updated,
                                    dag_hash, dag_version_id)
        values ($1::uuid, $2, $3, null, now(), now(), $4, $1::uuid)
        "#,
    )
    .bind(version)
    .bind(dag_id)
    .bind(&doc)
    .bind(
        format!("{:0<32}", dag_id)
            .chars()
            .take(32)
            .collect::<String>(),
    )
    .execute(&pool)
    .await
    .expect("serialized");

    let logical = "2026-01-01T00:00:00Z";
    sqlx::query(
        r#"
        insert into dag_run (id, dag_id, run_id, run_type, run_after, state, logical_date,
                             created_dag_version_id)
        values (nextval('dag_run_id_seq'), $1, 'run1', 'manual', $2::timestamptz, 'running',
                $2::timestamptz, $3::uuid)
        "#,
    )
    .bind(dag_id)
    .bind(logical)
    .bind(version)
    .execute(&pool)
    .await
    .expect("run");

    // (task_id, current_id, prev_id, try_number, prev_end, cur_end, retry_delay_override)
    let cases = vec![
        (
            "backoff_task",
            "00000000-0000-4000-8000-000000000011",
            "00000000-0000-4000-8000-000000000010",
            3,
            "2099-01-01T00:00:00Z",
            "2099-01-01T00:00:05Z",
            None,
        ),
        (
            "mapped_backoff",
            "00000000-0000-4000-8000-000000000021",
            "00000000-0000-4000-8000-000000000020",
            2,
            "2099-01-01T00:00:00Z",
            "2099-01-01T00:00:05Z",
            None,
        ),
        (
            "capped_task",
            "00000000-0000-4000-8000-000000000031",
            "00000000-0000-4000-8000-000000000030",
            4,
            "2099-01-01T00:00:00Z",
            "2099-01-01T00:00:05Z",
            None,
        ),
        (
            "override_task",
            "00000000-0000-4000-8000-000000000041",
            "00000000-0000-4000-8000-000000000040",
            2,
            "2099-01-01T00:00:00Z",
            "2099-01-01T00:00:05Z",
            Some(42.5),
        ),
        (
            "plain_task",
            "00000000-0000-4000-8000-000000000051",
            "00000000-0000-4000-8000-000000000050",
            2,
            "2099-01-01T00:00:00Z",
            "2099-01-01T00:00:05Z",
            None,
        ),
    ];

    for (task_id, cur_id, prev_id, try_number, prev_end, cur_end, override_secs) in &cases {
        // previous attempt (archived)
        sqlx::query(
            r#"
            insert into task_instance (id, task_id, dag_id, run_id, try_number, max_tries, pool,
                                       pool_slots, queue, state, working_set, end_date, dag_version_id)
            values ($1::uuid, $2, $3, 'run1', $4, 5, 'default_pool', 1, 'default',
                    'failed', false, $5::timestamptz, $6::uuid)
            "#,
        )
        .bind(*prev_id)
        .bind(*task_id)
        .bind(dag_id)
        .bind(try_number - 1)
        .bind(*prev_end)
        .bind(version)
        .execute(&pool)
        .await
        .expect("prev ti");

        // current attempt (up_for_retry, no retry_at)
        sqlx::query(
            r#"
            insert into task_instance (id, task_id, dag_id, run_id, try_number, max_tries, pool,
                                       pool_slots, queue, state, working_set, end_date,
                                       retry_delay_override, dag_version_id)
            values ($1::uuid, $2, $3, 'run1', $4, 5, 'default_pool', 1, 'default',
                    'up_for_retry', true, $5::timestamptz, $6, $7::uuid)
            "#,
        )
        .bind(*cur_id)
        .bind(*task_id)
        .bind(dag_id)
        .bind(*try_number)
        .bind(*cur_end)
        .bind(*override_secs)
        .bind(version)
        .execute(&pool)
        .await
        .expect("cur ti");
    }

    let scheduler = Scheduler::start(airflow_scheduler::SchedulerConfig {
        redis_url: String::new(),
        heartbeat_secs: 1.0,
        idle_sleep_secs: 0.1,
        parallel_slots: 32,
        max_dagruns_per_loop: 10,
        max_dagruns_per_loop_to_schedule: 20,
        max_tis_per_query: 1,
        orphaned_check_interval_secs: 300.0,
        task_queued_timeout_secs: 600.0,
        stuck_retries: 2,
        num_runs: 1,
        only_idle: false,
        max_consecutive_failed_dag_runs: 0,
    })
    .await
    .expect("scheduler");
    scheduler.run_once().await.expect("run_once");

    // 3.4.1 _compute_retry_deadline (same formula inputs, same hash).
    let expected: Vec<(&str, &str)> = vec![
        ("backoff_task", "2099-01-01T00:03:30+00:00"),
        ("mapped_backoff", "2099-01-01T00:00:48+00:00"),
        ("capped_task", "2099-01-01T00:01:30+00:00"),
        ("override_task", "2099-01-01T00:00:42.500000+00:00"),
        ("plain_task", "2099-01-01T00:05:00+00:00"),
    ];
    for (task_id, want) in expected {
        let got: Option<DateTime<Utc>> = sqlx::query_scalar(
            "select retry_at from task_instance where dag_id = $1 and run_id = 'run1' and task_id = $2 and working_set",
        )
        .bind(dag_id)
        .bind(task_id)
        .fetch_one(&pool)
        .await
        .expect("retry_at");
        let want_dt: DateTime<Utc> = want.parse().expect("want dt");
        assert_eq!(got, Some(want_dt), "retry_at for {task_id}");
    }
}
