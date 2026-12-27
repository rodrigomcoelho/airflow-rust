//! A note written through PATCH belongs to the live attempt only; the notes of archived attempts
//! are history. Needs a PostgreSQL server in `AIRFLOW_DAGS_DSN`; the test creates and drops its own
//! scratch database.

use airflow_db::scratch::ScratchDatabase;

/// `tasks.flow >> tasks.custom`, serialized by Airflow 3.4.1.
const DAG: &str = include_str!("fixtures/clear_cols.json");

#[tokio::test]
#[ignore = "needs a PostgreSQL server in AIRFLOW_DAGS_DSN"]
async fn patching_the_note_keeps_the_archived_attempts_notes() {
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
        "insert into dag_run (dag_id, run_id, run_type, run_after, state, conf, created_at, updated_at) \
         values ('clear_cols', 'r1', 'manual', now(), 'success', '{}', now(), now())",
        "insert into task_instance (id, task_id, dag_id, run_id, try_number, pool, pool_slots, state, working_set, task_display_name, priority_weight, max_tries, queue, hostname, unixname, custom_operator_name) \
         select ('00000000-0000-4000-8000-00000000001' || n)::uuid, 'flow', 'clear_cols', 'r1', n, 'p1', 1, 'success', \
             case when n = 2 then true end, 'flow', 1, 0, 'q1', '', '', '@task' from generate_series(1, 2) n",
        "insert into task_instance_note (ti_id, content, created_at, updated_at) \
         select id, 'try ' || try_number, now(), now() from task_instance",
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

    // Writing a note, then deleting it.
    for (body, live) in [(r#"{"note":"new"}"#, Some("new")), (r#"{"note":""}"#, None)] {
        airflow_dags::patch_task_instance(
            "clear_cols",
            "r1",
            "flow",
            body.as_bytes(),
            None,
            None,
            None,
            None,
            None,
            false,
        )
        .await
        .expect("patch");
        let notes: Vec<(i32, Option<String>)> = sqlx::query_as(
            "select ti.try_number::int, n.content from task_instance ti \
             left join task_instance_note n on n.ti_id = ti.id order by ti.try_number",
        )
        .fetch_all(&pool)
        .await
        .expect("notes");
        assert_eq!(
            notes,
            [
                (1, Some("try 1".to_string())),
                (2, live.map(str::to_string))
            ],
            "{body}"
        );
    }
}
