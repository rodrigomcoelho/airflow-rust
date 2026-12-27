//! `clearTaskInstances` reads the run's Dag like `DBDagBag._version_from_dag_run`: the version the
//! run was created with only when it has a `bundle_version`, else the latest one. Needs a
//! PostgreSQL server in `AIRFLOW_DAGS_DSN`; the test creates and drops its own scratch database.

use airflow_db::scratch::ScratchDatabase;

/// `tasks.flow >> tasks.custom`, serialized by Airflow 3.4.1. `flow` is in pool `p1`.
const DAG: &str = include_str!("fixtures/clear_cols.json");

#[tokio::test]
#[ignore = "needs a PostgreSQL server in AIRFLOW_DAGS_DSN"]
async fn clear_uses_the_latest_version_for_a_run_without_bundle_version() {
    let server = std::env::var("AIRFLOW_DAGS_DSN")
        .expect("AIRFLOW_DAGS_DSN (a PostgreSQL server, never the Airflow installation DSN)");
    let scratch = ScratchDatabase::migrated(&server).await;
    // The code under test connects through `airflow_db::pool()`, which reads this setting.
    unsafe { std::env::set_var("AIRFLOW__DATABASE__SQL_ALCHEMY_CONN", scratch.dsn()) };
    let pool = scratch.pool().clone();
    for sql in [
        "insert into dag_bundle (name, active, template_params) values ('dags-folder', true, '{}') on conflict do nothing",
        "insert into dag (dag_id, is_paused, is_stale, bundle_name, fileloc, timetable_type, \
             partition_mapper_info, max_active_tasks, max_consecutive_failed_dag_runs, has_task_concurrency_limits) \
         values ('clear_cols', true, false, 'dags-folder', '/opt/airflow/dags/clear_cols.py', \
             'airflow.timetables.simple.NullTimetable', '[]', 16, 0, false)",
        "insert into dag_version (id, version_number, dag_id, bundle_name, created_at, last_updated) \
         select ('00000000-0000-4000-8000-00000000000' || n)::uuid, n, 'clear_cols', 'dags-folder', now(), now() \
         from generate_series(1, 2) n",
        "insert into dag_run (dag_id, run_id, run_type, run_after, state, conf, bundle_version, created_dag_version_id, created_at, updated_at) \
         select 'clear_cols', r.run_id, 'manual', now(), 'success', '{}', r.bundle_version, '00000000-0000-4000-8000-000000000001', now(), now() \
         from (values ('local', null), ('pinned', 'abc')) as r(run_id, bundle_version)",
        "insert into task_instance (id, task_id, dag_id, run_id, state, try_number, max_tries, pool, pool_slots, queue, \
             priority_weight, operator, working_set, hostname, unixname, task_display_name, dag_version_id) \
         select gen_random_uuid(), 'flow', 'clear_cols', run_id, 'success', 1, 2, 'p1', 1, 'q1', \
             2, '_PythonDecoratedOperator', true, '', '', 'flow', created_dag_version_id from dag_run",
    ] {
        sqlx::query(sql).execute(&pool).await.expect(sql);
    }
    // Version 2 moves `flow` to another pool.
    for (version, data) in [
        (1, DAG.to_string()),
        (2, DAG.replace(r#""pool": "p1""#, r#""pool": "p_new""#)),
    ] {
        sqlx::query(
            "insert into serialized_dag (id, dag_id, data, created_at, last_updated, dag_hash, dag_version_id) \
             values (gen_random_uuid(), 'clear_cols', $1::jsonb, now(), now(), $2, \
                 ('00000000-0000-4000-8000-00000000000' || $3::text)::uuid)",
        )
        .bind(data)
        .bind(format!("{version:032}"))
        .bind(version)
        .execute(&pool)
        .await
        .expect("serialized");
    }

    for (run_id, expected) in [("local", "p_new"), ("pinned", "p1")] {
        let body = format!(r#"{{"dag_run_id":"{run_id}","dry_run":false,"only_failed":false}}"#);
        airflow_dags::clear_task_instances("clear_cols", body.as_bytes(), None)
            .await
            .expect("clear");
        let used: String = sqlx::query_scalar(
            "select pool::text from task_instance where run_id = $1 and working_set",
        )
        .bind(run_id)
        .fetch_one(&pool)
        .await
        .expect("pool");
        assert_eq!(used, expected, "{run_id}");
    }
}
