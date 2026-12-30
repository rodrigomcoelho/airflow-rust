//! `/ui/calendar/{dag_id}` with a run that has no date. Needs a PostgreSQL server in
//! `AIRFLOW_DAGS_DSN`; the test creates and drops its own scratch database.

use airflow_api_core::ui::calendar::calendar;
use airflow_db::scratch::ScratchDatabase;

#[tokio::test]
#[ignore = "needs a PostgreSQL server in AIRFLOW_DAGS_DSN"]
async fn a_run_without_a_date_is_a_500_unless_a_date_filter_excludes_it() {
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
         values ('d', true, false, 'dags-folder', '/opt/airflow/dags/d.py', \
             'airflow.timetables.simple.NullTimetable', '[]', 16, 0, false)",
        "insert into dag_version (id, version_number, dag_id, bundle_name, created_at, last_updated) \
         values ('00000000-0000-4000-8000-000000000001', 1, 'd', 'dags-folder', now(), now())",
        "insert into serialized_dag (id, dag_id, data, created_at, last_updated, dag_hash, dag_version_id) \
         select id, 'd', '{\"__version\": 3, \"dag\": {\"dag_id\": \"d\", \"tasks\": []}}', now(), now(), \
             lpad('1', 32, '0'), id from dag_version",
        "insert into dag_run (dag_id, run_id, run_type, run_after, logical_date, state) values \
             ('d', 'dated', 'manual', now(), '2026-01-15T06:00:00Z', 'success'), \
             ('d', 'undated', 'manual', now(), null, 'success')",
    ] {
        sqlx::query(sql).execute(&pool).await.expect(sql);
    }

    let error = calendar("d", "").await.expect_err("a run without a date");
    assert_eq!(error.status(), 500);

    let filtered = calendar("d", "logical_date_gte=2026-01-01T00%3A00%3A00Z")
        .await
        .expect("the filter leaves the undated run out");
    assert_eq!(filtered.total_entries, 1);
    assert_eq!(filtered.dag_runs[0].date, "2026-01-15T00:00:00Z");
}
