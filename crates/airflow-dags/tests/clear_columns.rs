//! `clearTaskInstances` writes the task's columns like `TaskInstance.refresh_from_task`, and keeps
//! the columns of a task that left the Dag. Needs a PostgreSQL server in `AIRFLOW_DAGS_DSN`; the
//! test creates and drops its own scratch database.

use airflow_db::scratch::ScratchDatabase;
use sqlx::Row;

/// `tasks.flow >> tasks.custom`, serialized by Airflow 3.4.1.
const DAG: &str = include_str!("fixtures/clear_cols.json");

#[tokio::test]
#[ignore = "needs a PostgreSQL server in AIRFLOW_DAGS_DSN"]
async fn clear_writes_the_operator_columns_and_keeps_removed_tasks() {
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
         values ('00000000-0000-4000-8000-000000000001', 1, 'clear_cols', 'dags-folder', now(), now())",
        "insert into dag_run (dag_id, run_id, run_type, run_after, state, conf, created_dag_version_id, created_at, updated_at) \
         values ('clear_cols', 'r1', 'manual', now(), 'success', '{}', '00000000-0000-4000-8000-000000000001', now(), now())",
        // `old_*` are no longer in the Dag; `*_new` never ran and are cleared in place.
        "insert into task_instance (id, task_id, dag_id, run_id, state, try_number, max_tries, pool, pool_slots, queue, \
             priority_weight, operator, custom_operator_name, is_stub, working_set, hostname, unixname, task_display_name, dag_version_id) \
         select gen_random_uuid(), t.task_id, 'clear_cols', 'r1', t.state, t.try_number, t.max_tries, t.pool, 1, t.queue, \
             7, t.operator, t.name, false, true, '', '', t.task_id, '00000000-0000-4000-8000-000000000001' \
         from (values ('flow', 'success', 1, 2, 'p1', 'q1', '_PythonDecoratedOperator', '@task'), \
                      ('custom', null, 0, 0, 'p2', 'default', 'MyOp', '@mine'), \
                      ('old_done', 'success', 1, 5, 'p_old', 'q_old', 'BashOperator', 'Bash'), \
                      ('old_new', null, 0, 4, 'p_old', 'q_old', 'BashOperator', 'Bash')) \
             as t(task_id, state, try_number, max_tries, pool, queue, operator, name)",
    ] {
        sqlx::query(sql).execute(&pool).await.expect(sql);
    }
    sqlx::query(
        "insert into serialized_dag (id, dag_id, data, created_at, last_updated, dag_hash, dag_version_id) \
         values ('00000000-0000-4000-8000-000000000002', 'clear_cols', $1::jsonb, now(), now(), \
             '0123456789abcdef0123456789abcdef', '00000000-0000-4000-8000-000000000001')",
    )
    .bind(DAG)
    .execute(&pool)
    .await
    .expect("serialized");

    airflow_dags::clear_task_instances(
        "clear_cols",
        br#"{"dag_run_id":"r1","dry_run":false,"only_failed":false}"#,
        None,
    )
    .await
    .expect("clear");

    let rows: Vec<String> = sqlx::query(
        "select concat_ws(' ', task_id, try_number, max_tries, pool, queue, priority_weight, operator, \
                custom_operator_name, is_stub) as line \
         from task_instance where working_set and state is null order by task_id",
    )
    .fetch_all(&pool)
    .await
    .expect("rows")
    .iter()
    .map(|row| row.get("line"))
    .collect();
    assert_eq!(
        rows,
        [
            "custom 0 0 p2 default 1 MyOp @mine f",
            "flow 2 3 p1 q1 2 _PythonDecoratedOperator @task f",
            "old_done 2 5 p_old q_old 7 BashOperator Bash f",
            "old_new 0 4 p_old q_old 7 BashOperator Bash f",
        ]
    );
}
